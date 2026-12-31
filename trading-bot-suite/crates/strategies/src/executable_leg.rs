//! Shared event-driven controller for the three selected fifteen-minute
//! crypto-contract bots.
//!
//! This module classifies the executable YES/NO path. It does not forecast a
//! fixed-horizon fair value and it never performs order economics. The desktop
//! runtime first receives a causal transition from this controller and only
//! then sizes and validates the concrete venue order.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use bot_domain::{
    Asset, CausalMarketState, Outcome, PriceMicros, QuantityCenticontracts, SourceSnapshot,
    SourceStatus, SourceValue, StructuralEntryBasis, TradeAggressor,
};
use serde::{Deserialize, Serialize};

const MAX_BOOK_POINTS: usize = 512;
const MAX_TRADE_POINTS: usize = 512;
const MAX_EXTERNAL_TRADES_PER_SOURCE: usize = 128;
const MAX_EXTERNAL_BOOK_EVENTS_PER_SOURCE: usize = 128;
const MAX_VENUE_RETURNS: usize = 64;
const MAX_LOCAL_ENTRY_IDENTITIES: usize = 32;
const DEFAULT_MARKET_MAX_AGE_NS: u64 = 3_000_000_000;
const DEFAULT_EXTERNAL_MAX_AGE_NS: u64 = 3_000_000_000;
const DEFAULT_REFERENCE_MAX_AGE_NS: u64 = 5_000_000_000;

/// Registry text lives beside the controller so the UI cannot describe the
/// superseded fixed-horizon overlays while production runs this state machine.
#[must_use]
pub fn mechanism_identity(strategy_id: &str) -> Option<(&'static str, &'static str, &'static str)> {
    match strategy_id {
        "btc-latency-rescue" => Some((
            "BTC Multi-Source Executable Leg",
            "provider lead + exact Kalshi ladder/trades -> structural leg transitions",
            "Provider-specific BTC impulses and genuine flow can lead, while exact Kalshi YES/NO ladders, trades, depletion, replenishment, and price acceleration define executable entry, hold, reversal, and re-arm transitions. No fixed-horizon fair value or static resale target controls an order.",
        )),
        "doge-aggressive-extremum" => Some((
            "DOGE Multi-Source Executable Leg",
            "venue/Kalshi overshoot and resumption -> structural leg transitions",
            "DOGE venue leaders, dispersion, genuine flow, official-reference context, and exact Kalshi path state detect overshoot reversals, continuations, pullbacks, resumptions, and exhaustion symmetrically on YES and NO without a rolling-mean recovery forecast. The preserved DOGE C/C++ tree is archival and qualification-only; it has no production order authority.",
        )),
        "sol-flow-exhaustion" => Some((
            "SOL Multi-Source Executable Leg",
            "genuine venue flow + Kalshi impact/replenishment -> structural leg transitions",
            "Provider-specific SOL impulses and genuine trade flow combine with exact Kalshi ladders, trades, impact, replenishment, and optional observed specialists to identify advancing and exhausting contract-price legs. Missing specialists degrade evidence rather than vetoing action.",
        )),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegPhase {
    Quiet,
    Ignition,
    Advancement,
    Pullback,
    Resumption,
    Exhaustion,
    Reversal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegAction {
    Observe,
    Enter,
    Hold,
    Exit,
    Rearm,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SideBookState {
    pub bid: Option<PriceMicros>,
    pub ask: Option<PriceMicros>,
    pub bid_quantity: QuantityCenticontracts,
    pub ask_quantity: QuantityCenticontracts,
    pub bid_depth: QuantityCenticontracts,
    pub ask_depth: QuantityCenticontracts,
}

impl SideBookState {
    fn liquidation_bid_raw(self) -> Option<i64> {
        self.bid.map(PriceMicros::raw)
    }

    fn spread_raw(self) -> Option<i64> {
        Some(self.ask?.raw().saturating_sub(self.bid?.raw()).max(0))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LegMetrics {
    pub fast_move_micros: i64,
    pub medium_move_micros: i64,
    pub slow_move_micros: i64,
    pub fast_bid_move_micros: i64,
    pub medium_bid_move_micros: i64,
    pub slow_bid_move_micros: i64,
    pub fast_ask_move_micros: i64,
    pub medium_ask_move_micros: i64,
    pub slow_ask_move_micros: i64,
    pub recent_advancing_steps: u8,
    pub recent_retreat_steps: u8,
    pub acceleration_micros: i64,
    pub fast_elapsed_ms: u64,
    pub medium_elapsed_ms: u64,
    pub slow_elapsed_ms: u64,
    pub fast_velocity_micros_per_second: f64,
    pub medium_velocity_micros_per_second: f64,
    pub slow_velocity_micros_per_second: f64,
    pub acceleration_micros_per_second_squared: f64,
    pub noise_scale_micros: i64,
    pub spread_micros: i64,
    pub spread_change_micros: i64,
    pub bid_depth_change_centis: i64,
    pub ask_depth_change_centis: i64,
    pub kalshi_trade_flow: f64,
    pub kalshi_trade_impact: f64,
    pub recent_kalshi_trade_count: usize,
    pub supportive_kalshi_trade_count: usize,
    pub opposing_kalshi_trade_count: usize,
    pub latest_kalshi_trade_id: Option<String>,
    pub latest_kalshi_trade_received_at_ns: Option<u64>,
    pub latest_kalshi_trade_outcome: Option<Outcome>,
    pub latest_kalshi_trade_aggressor: Option<TradeAggressor>,
    pub latest_kalshi_trade_price: Option<PriceMicros>,
    pub latest_kalshi_trade_quantity: Option<f64>,
    pub depth_pressure: f64,
    pub replenishment_pressure: f64,
    pub post_peak_kalshi_trade_flow: f64,
    pub post_peak_depth_pressure: f64,
    pub post_peak_path_move_micros: i64,
    pub post_peak_external_evidence: f64,
    pub post_peak_adverse_channels: usize,
    pub post_peak_event_count: usize,
    #[serde(default)]
    pub post_peak_trade_event_count: usize,
    #[serde(default)]
    pub post_peak_depth_event_count: usize,
    #[serde(default)]
    pub post_peak_price_event_count: usize,
    #[serde(default)]
    pub post_peak_external_event_count: usize,
    #[serde(default)]
    pub post_peak_adverse_trade_event_count: usize,
    #[serde(default)]
    pub post_peak_adverse_depth_event_count: usize,
    #[serde(default)]
    pub post_peak_adverse_external_event_count: usize,
    /// Number of independently deduplicated provider families with a fresh
    /// structured move against the owned outcome after its executable peak.
    /// Several sockets or feature views from one venue remain one family.
    #[serde(default)]
    pub post_peak_adverse_provider_family_count: usize,
    pub peak_bid_at_ns: Option<u64>,
    pub current_liquidation_limit: Option<PriceMicros>,
    pub current_liquidation_average_price: Option<PriceMicros>,
    pub current_liquidation_notional_micros: Option<i64>,
    pub peak_liquidation_limit: Option<PriceMicros>,
    pub peak_liquidation_average_price: Option<PriceMicros>,
    pub peak_liquidation_notional_micros: Option<i64>,
    pub external_impulse: f64,
    pub external_trade_flow: f64,
    pub external_book_pressure: f64,
    /// Signed strength of the newest uninterrupted provider trade run.
    pub provider_flow_persistence: f64,
    /// Signed evidence that the newest provider trade run reversed the
    /// immediately preceding run on that same source.
    pub provider_flow_flip: f64,
    pub provider_flow_transition_at_ns: Option<u64>,
    /// The completed executable run immediately before the current trailing
    /// run. DOGE uses this measured path provenance to distinguish a turn from
    /// an arbitrary mean-reversion forecast.
    pub completed_prior_run_micros: i64,
    pub completed_prior_run_steps: u8,
    pub reference_impulse: f64,
    pub basis_impulse: f64,
    /// Share of provider-family evidence quoted in USDT and therefore
    /// requiring the observed USD/USDT basis conversion.
    pub basis_family_share: f64,
    pub specialist_impulse: f64,
    pub reference_value: Option<f64>,
    pub strike: Option<f64>,
    pub reference_distance_bps: Option<f64>,
    pub reference_window_average: Option<f64>,
    pub reference_window_distance_bps: Option<f64>,
    pub settlement_window_count: Option<u32>,
    pub time_to_close_ms: Option<i64>,
    pub evidence_micros: f64,
    pub opposing_evidence_micros: f64,
    pub provider_breadth: usize,
    pub provider_dispersion: f64,
    pub provider_leaders: Vec<String>,
    pub provider_contributions: Vec<ProviderContribution>,
    pub specialist_contributions: Vec<SpecialistContribution>,
    pub recent_ordered_event_ids: Vec<String>,
    pub degraded_sources: Vec<String>,
    pub explicitly_non_authoritative_sources: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ProviderContribution {
    pub provider: String,
    pub source_id: String,
    pub source_time_ms: Option<i64>,
    pub received_at_ns: u64,
    pub age_ms: u64,
    #[serde(default)]
    pub price_impulse_received_at_ns: u64,
    #[serde(default)]
    pub trade_flow_received_at_ns: u64,
    #[serde(default)]
    pub book_move_received_at_ns: u64,
    #[serde(default)]
    pub book_change_received_at_ns: u64,
    pub last_price: Option<f64>,
    #[serde(default)]
    pub last_bid: Option<f64>,
    #[serde(default)]
    pub last_ask: Option<f64>,
    pub reported_reliability: Option<f64>,
    pub normalized_impulse: f64,
    pub directional_return_run: i8,
    pub genuine_trade_flow: f64,
    pub recent_trade_count: usize,
    pub bid_quantity: Option<f64>,
    pub ask_quantity: Option<f64>,
    #[serde(default)]
    pub book_move_impulse: f64,
    pub book_quantity_change_pressure: f64,
    #[serde(default)]
    pub recent_book_event_count: usize,
    pub book_pressure: f64,
    pub kalshi_response_micros: i64,
    pub unincorporated_fraction: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SpecialistContribution {
    pub source_id: String,
    pub age_ms: u64,
    /// Truthful role of the observed specialist fields. This makes it clear
    /// when a source describes network/liquidity conditions rather than the
    /// direction of the SOL contract leg.
    #[serde(default)]
    pub observed_role: String,
    #[serde(default)]
    pub primary_value: f64,
    #[serde(default)]
    pub secondary_value: f64,
    #[serde(default)]
    pub tertiary_value: f64,
    #[serde(default)]
    pub directional_authority: bool,
    pub signed_contribution: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LegTransition {
    pub asset: Asset,
    pub contract_generation: u64,
    pub causal_cut_ns: u64,
    pub book_version: u64,
    pub leg_id: u64,
    pub transition_id: u64,
    pub prior_phase: LegPhase,
    pub phase: LegPhase,
    pub action: LegAction,
    pub side: Option<Outcome>,
    #[serde(default)]
    pub entry_basis: StructuralEntryBasis,
    pub urgency: f64,
    pub book: Option<SideBookState>,
    pub metrics: LegMetrics,
    pub causes: Vec<String>,
}

impl LegTransition {
    #[must_use]
    pub fn is_entry(&self) -> bool {
        self.action == LegAction::Enter && self.side.is_some()
    }

    #[must_use]
    pub fn is_exit(&self) -> bool {
        self.action == LegAction::Exit && self.side.is_some()
    }
}

#[derive(Debug, Clone, Copy)]
struct BookPoint {
    at_ns: u64,
    version: u64,
    yes: SideBookState,
    no: SideBookState,
}

impl BookPoint {
    const fn side(self, outcome: Outcome) -> SideBookState {
        match outcome {
            Outcome::Yes => self.yes,
            Outcome::No => self.no,
        }
    }
}

#[derive(Debug, Clone)]
struct TradePoint {
    identity: String,
    at_ns: u64,
    outcome: Outcome,
    aggressor: TradeAggressor,
    price: PriceMicros,
    quantity: f64,
    yes_bid_raw_at_event: Option<i64>,
    no_bid_raw_at_event: Option<i64>,
}

impl TradePoint {
    fn bid_raw_at_event(&self, outcome: Outcome) -> Option<i64> {
        match outcome {
            Outcome::Yes => self.yes_bid_raw_at_event,
            Outcome::No => self.no_bid_raw_at_event,
        }
    }
}

#[derive(Debug, Clone)]
struct ExternalTradePoint {
    identity: String,
    at_ns: u64,
    source_time_ms: Option<i64>,
    price: f64,
    signed_quantity: f64,
}

#[derive(Debug, Clone)]
struct ExternalBookPoint {
    identity: String,
    at_ns: u64,
    coherent_price_return: f64,
    pressure: Option<f64>,
}

#[derive(Debug, Clone)]
struct BookDeltaPoint {
    identity: String,
    at_ns: u64,
    outcome: Outcome,
    price: PriceMicros,
    quantity_delta: i64,
}

#[derive(Debug, Clone, Copy)]
struct VenueReturnPoint {
    at_ns: u64,
    value: f64,
    kalshi_yes_bid_raw: Option<i64>,
}

#[derive(Debug, Clone, Default)]
struct VenueState {
    last_version: u64,
    last_received_ns: u64,
    last_source_time_ms: Option<i64>,
    last_price: Option<f64>,
    last_price_change_ns: u64,
    last_bid: Option<f64>,
    last_ask: Option<f64>,
    last_book_move: f64,
    returns: VecDeque<VenueReturnPoint>,
    bid_quantity: Option<f64>,
    ask_quantity: Option<f64>,
    bid_quantity_change: Option<f64>,
    ask_quantity_change: Option<f64>,
}

#[derive(Debug, Clone, Default)]
struct AssetEvidence {
    impulse: f64,
    trade_flow: f64,
    book_pressure: f64,
    flow_persistence: f64,
    flow_flip: f64,
    flow_transition_at_ns: Option<u64>,
    reference: f64,
    basis: f64,
    basis_family_share: f64,
    specialist: f64,
    breadth: usize,
    dispersion: f64,
    return_scale: f64,
    providers: Vec<ProviderContribution>,
    specialists: Vec<SpecialistContribution>,
}

// These booleans are independent observed entry routes/attributions, not a
// combinatorial controller state that should be collapsed into one enum.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, Default)]
struct EntryAssessment {
    local: bool,
    external: bool,
    local_strength: f64,
    external_strength: f64,
    latest_structure_ns: u64,
    btc_provider_lead: bool,
    doge_overshoot_turn: bool,
    sol_flow_transition: bool,
}

/// An entry intent emitted by this controller process. The causal cut is an
/// `Instant`-domain value and is therefore meaningful only while this process
/// is alive. The durable private lifecycle keeps the leg/transition identity,
/// while a restarted controller deliberately re-anchors causal comparisons to
/// its first reconciled current-process cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalEntryIdentity {
    contract_generation: u64,
    leg_id: u64,
    transition_id: u64,
    causal_cut_ns: u64,
}

impl EntryAssessment {
    const fn eligible(self) -> bool {
        self.local || self.external
    }

    fn selection_strength(self) -> f64 {
        let local = if self.local {
            self.local_strength
        } else {
            f64::NEG_INFINITY
        };
        let external = if self.external {
            self.external_strength
        } else {
            f64::NEG_INFINITY
        };
        local.max(external)
    }
}

// Stream validity, retained thesis context, ownership, and pending mutation
// are orthogonal lifecycle facts with independent reset rules.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct ExecutableLegController {
    asset: Asset,
    market_max_age_ns: u64,
    external_max_age_ns: u64,
    reference_max_age_ns: u64,
    contract_generation: u64,
    /// Monotonic within one contract generation. A public book reset starts a
    /// new exchange-sequence namespace because reconnects may reuse trade or
    /// delta sequence values from the abandoned stream.
    kalshi_path_epoch: u64,
    history: VecDeque<BookPoint>,
    price_history: VecDeque<BookPoint>,
    kalshi_trades: VecDeque<TradePoint>,
    external_trades: BTreeMap<String, VecDeque<ExternalTradePoint>>,
    external_books: BTreeMap<String, VecDeque<ExternalBookPoint>>,
    book_deltas: VecDeque<BookDeltaPoint>,
    seen_trade_ids: BTreeSet<String>,
    seen_trade_order: VecDeque<String>,
    venues: BTreeMap<String, VenueState>,
    reference_source_id: Option<String>,
    reference_level: Option<f64>,
    prior_reference_level: Option<f64>,
    reference_received_ns: u64,
    basis_source_id: Option<String>,
    basis_level: Option<f64>,
    prior_basis_level: Option<f64>,
    basis_received_ns: u64,
    last_causal_event_ns: u64,
    kalshi_stream_valid: bool,
    active_side: Option<Outcome>,
    active_entry_basis: StructuralEntryBasis,
    retained_external_entry_thesis: bool,
    phase: LegPhase,
    prior_phase: LegPhase,
    phase_causal_cut_ns: u64,
    leg_id: u64,
    transition_id: u64,
    locally_emitted_entries: VecDeque<LocalEntryIdentity>,
    entry_emitted_transition: Option<u64>,
    entry_emitted_ladder_fingerprint: Option<u64>,
    entry_emitted_quantity: Option<QuantityCenticontracts>,
    owned_origin_liquidation_notional_micros: Option<i64>,
    tracked_owned_quantity: QuantityCenticontracts,
    owned_has_progressed: bool,
    peak_bid: Option<PriceMicros>,
    peak_liquidation_notional_micros: Option<i64>,
    peak_bid_at_ns: Option<u64>,
    was_owned: bool,
    exit_pending: bool,
    last_exit_ladder_fingerprint: Option<u64>,
    last_exit_causal_cut_ns: u64,
    last_owned_causal_cut_ns: u64,
    owned_since_causal_cut_ns: u64,
    rearm_after_causal_cut_ns: Option<u64>,
}

impl ExecutableLegController {
    #[must_use]
    pub fn new(asset: Asset) -> Self {
        Self {
            asset,
            market_max_age_ns: DEFAULT_MARKET_MAX_AGE_NS,
            external_max_age_ns: DEFAULT_EXTERNAL_MAX_AGE_NS,
            reference_max_age_ns: DEFAULT_REFERENCE_MAX_AGE_NS,
            contract_generation: 0,
            kalshi_path_epoch: 0,
            history: VecDeque::with_capacity(MAX_BOOK_POINTS),
            price_history: VecDeque::with_capacity(MAX_BOOK_POINTS),
            kalshi_trades: VecDeque::with_capacity(MAX_TRADE_POINTS),
            external_trades: BTreeMap::new(),
            external_books: BTreeMap::new(),
            book_deltas: VecDeque::with_capacity(MAX_TRADE_POINTS),
            seen_trade_ids: BTreeSet::new(),
            seen_trade_order: VecDeque::with_capacity(MAX_TRADE_POINTS.saturating_mul(4)),
            venues: BTreeMap::new(),
            reference_source_id: None,
            reference_level: None,
            prior_reference_level: None,
            reference_received_ns: 0,
            basis_source_id: None,
            basis_level: None,
            prior_basis_level: None,
            basis_received_ns: 0,
            last_causal_event_ns: 0,
            kalshi_stream_valid: false,
            active_side: None,
            active_entry_basis: StructuralEntryBasis::Unspecified,
            retained_external_entry_thesis: false,
            phase: LegPhase::Quiet,
            prior_phase: LegPhase::Quiet,
            phase_causal_cut_ns: 0,
            leg_id: 0,
            transition_id: 0,
            locally_emitted_entries: VecDeque::with_capacity(MAX_LOCAL_ENTRY_IDENTITIES),
            entry_emitted_transition: None,
            entry_emitted_ladder_fingerprint: None,
            entry_emitted_quantity: None,
            owned_origin_liquidation_notional_micros: None,
            tracked_owned_quantity: QuantityCenticontracts::ZERO,
            owned_has_progressed: false,
            peak_bid: None,
            peak_liquidation_notional_micros: None,
            peak_bid_at_ns: None,
            was_owned: false,
            exit_pending: false,
            last_exit_ladder_fingerprint: None,
            last_exit_causal_cut_ns: 0,
            last_owned_causal_cut_ns: 0,
            owned_since_causal_cut_ns: 0,
            rearm_after_causal_cut_ns: None,
        }
    }

    #[must_use]
    pub const fn asset(&self) -> Asset {
        self.asset
    }

    pub fn set_freshness(
        &mut self,
        market_max_age_ms: u64,
        external_max_age_ms: u64,
        reference_max_age_ms: u64,
    ) {
        self.market_max_age_ns = market_max_age_ms.max(1).saturating_mul(1_000_000);
        self.external_max_age_ns = external_max_age_ms.max(1).saturating_mul(1_000_000);
        self.reference_max_age_ns = reference_max_age_ms.max(1).saturating_mul(1_000_000);
    }

    /// Start a fresh causal measurement epoch after the bounded ordered queue
    /// reports a gap. Latest snapshots may establish new baselines, but events
    /// from the incomplete span cannot create an entry or exit. Durable owned
    /// quantity/high-water state is intentionally retained and may be compared
    /// with a later exact executable book.
    pub fn recover_ordered_gap(&mut self, recovery_cut_ns: u64) {
        self.reset_kalshi_path_epoch();
        self.external_trades.clear();
        self.external_books.clear();
        self.venues.clear();
        self.seen_trade_ids.clear();
        self.seen_trade_order.clear();
        self.reference_source_id = None;
        self.reference_level = None;
        self.prior_reference_level = None;
        self.reference_received_ns = 0;
        self.basis_source_id = None;
        self.basis_level = None;
        self.prior_basis_level = None;
        self.basis_received_ns = 0;
        self.last_causal_event_ns = self.last_causal_event_ns.max(recovery_cut_ns);
        self.locally_emitted_entries.clear();
        if !self.was_owned {
            self.rearm_after_causal_cut_ns = Some(recovery_cut_ns);
        }
    }

    #[must_use]
    pub fn ready(&self) -> bool {
        self.kalshi_stream_valid && self.history.back().is_some()
    }

    #[must_use]
    pub fn required_market_ready(&self, market: &CausalMarketState) -> bool {
        market
            .sources
            .get("kalshi-active-market")
            .is_some_and(|source| {
                source.status == SourceStatus::Ready
                    && market.now_ns.saturating_sub(source.received_at_ns) <= self.market_max_age_ns
                    && matches!(
                        &source.value,
                        SourceValue::KalshiBook { book }
                            if book.version == market.kalshi_book.version
                    )
            })
            && [Outcome::Yes, Outcome::No].into_iter().any(|side| {
                let book = side_book(&market.kalshi_book, side);
                (book.bid.is_some() && !book.bid_quantity.is_zero())
                    || (book.ask.is_some() && !book.ask_quantity.is_zero())
            })
    }

    pub fn reset_contract(&mut self, contract_generation: u64) {
        // The Kalshi contract changes every fifteen minutes; the underlying
        // crypto market does not. Preserve fresh provider returns, genuine
        // external trades, and official-reference continuity so the first
        // move of the successor contract can use evidence that began just
        // before the boundary. Kalshi path/order state is contract-local and
        // must start clean.
        self.contract_generation = contract_generation;
        self.kalshi_path_epoch = 0;
        self.history.clear();
        self.price_history.clear();
        self.kalshi_trades.clear();
        self.book_deltas.clear();
        self.kalshi_stream_valid = false;
        for venue in self.venues.values_mut() {
            // A response anchor belongs to the old binary contract. Retain
            // the underlying return but do not compare the successor's price
            // with the predecessor's Kalshi executable bid.
            for point in &mut venue.returns {
                point.kalshi_yes_bid_raw = None;
            }
        }
        self.active_side = None;
        self.active_entry_basis = StructuralEntryBasis::Unspecified;
        self.retained_external_entry_thesis = false;
        self.phase = LegPhase::Quiet;
        self.prior_phase = LegPhase::Quiet;
        self.phase_causal_cut_ns = 0;
        self.leg_id = 0;
        self.transition_id = 0;
        self.locally_emitted_entries.clear();
        self.entry_emitted_transition = None;
        self.entry_emitted_ladder_fingerprint = None;
        self.entry_emitted_quantity = None;
        self.owned_origin_liquidation_notional_micros = None;
        self.tracked_owned_quantity = QuantityCenticontracts::ZERO;
        self.owned_has_progressed = false;
        self.peak_bid = None;
        self.peak_liquidation_notional_micros = None;
        self.peak_bid_at_ns = None;
        self.was_owned = false;
        self.exit_pending = false;
        self.last_exit_ladder_fingerprint = None;
        self.last_exit_causal_cut_ns = 0;
        self.last_owned_causal_cut_ns = 0;
        self.owned_since_causal_cut_ns = 0;
        self.rearm_after_causal_cut_ns = None;
    }

    /// Admit a raw ordered event before any latest-value coalescing can erase
    /// it. Returns true only for event types owned by this controller.
    pub fn observe_ordered(
        &mut self,
        market: &CausalMarketState,
        source: &SourceSnapshot,
        admission_ns: u64,
    ) -> bool {
        if source.asset != self.asset || source.received_at_ns > admission_ns {
            return false;
        }
        if matches!(&source.value, SourceValue::KalshiBookReset) {
            self.reset_kalshi_path_epoch();
            self.last_causal_event_ns = self.last_causal_event_ns.max(source.received_at_ns);
            return true;
        }
        if source.status != SourceStatus::Ready {
            return false;
        }
        match &source.value {
            SourceValue::KalshiTrade {
                trade_id,
                outcome,
                aggressor,
                price,
                quantity,
                ..
            } => {
                let causal_book = self.history.back().copied();
                let identity = format!(
                    "kalshi:g{}:e{}:{}:{trade_id}",
                    self.contract_generation,
                    self.kalshi_path_epoch,
                    market.active_ticker.as_deref().unwrap_or("unknown"),
                );
                if self.remember_trade(&identity) {
                    self.last_causal_event_ns =
                        self.last_causal_event_ns.max(source.received_at_ns);
                    push_bounded(
                        &mut self.kalshi_trades,
                        TradePoint {
                            identity,
                            at_ns: source.received_at_ns,
                            outcome: *outcome,
                            aggressor: *aggressor,
                            price: *price,
                            quantity: quantity.as_f64(),
                            yes_bid_raw_at_event: causal_book
                                .and_then(|point| point.yes.liquidation_bid_raw()),
                            no_bid_raw_at_event: causal_book
                                .and_then(|point| point.no.liquidation_bid_raw()),
                        },
                        MAX_TRADE_POINTS,
                    );
                }
                true
            }
            SourceValue::ExternalTrade {
                trade_id,
                price,
                quantity,
                aggressor,
                ..
            } => {
                self.observe_venue(
                    &source.source_id,
                    source.version,
                    source.source_time_ms,
                    source.received_at_ns,
                    *price,
                    None,
                    None,
                    None,
                    None,
                    false,
                    self.history
                        .back()
                        .and_then(|point| point.yes.liquidation_bid_raw()),
                );
                let identity = format!("{}:{trade_id}", source.source_id);
                if self.remember_trade(&identity) {
                    self.last_causal_event_ns =
                        self.last_causal_event_ns.max(source.received_at_ns);
                    let direction = match aggressor {
                        TradeAggressor::Buy => 1.0,
                        TradeAggressor::Sell => -1.0,
                        TradeAggressor::Unknown => 0.0,
                    };
                    push_bounded(
                        self.external_trades
                            .entry(source.source_id.clone())
                            .or_insert_with(|| {
                                VecDeque::with_capacity(MAX_EXTERNAL_TRADES_PER_SOURCE)
                            }),
                        ExternalTradePoint {
                            identity,
                            at_ns: source.received_at_ns,
                            source_time_ms: source.source_time_ms,
                            price: *price,
                            signed_quantity: direction * quantity.max(0.0),
                        },
                        MAX_EXTERNAL_TRADES_PER_SOURCE,
                    );
                }
                true
            }
            SourceValue::ExternalBook {
                price,
                bid,
                ask,
                bid_quantity,
                ask_quantity,
                ..
            } if is_directional_public_source(&source.source_id) => {
                let accepted = self.observe_venue(
                    &source.source_id,
                    source.version,
                    source.source_time_ms,
                    source.received_at_ns,
                    *price,
                    *bid,
                    *ask,
                    *bid_quantity,
                    *ask_quantity,
                    true,
                    self.history
                        .back()
                        .and_then(|point| point.yes.liquidation_bid_raw()),
                );
                if accepted {
                    self.record_external_book_event(
                        &source.source_id,
                        source.version,
                        source.received_at_ns,
                    );
                }
                accepted
            }
            SourceValue::KalshiBookDelta {
                outcome,
                price,
                quantity_delta,
                sequence,
                book,
            } => {
                let identity = format!(
                    "kalshi-delta:g{}:e{}:{}:{sequence}",
                    self.contract_generation,
                    self.kalshi_path_epoch,
                    market.active_ticker.as_deref().unwrap_or("unknown"),
                );
                if self.remember_trade(&identity) {
                    self.last_causal_event_ns =
                        self.last_causal_event_ns.max(source.received_at_ns);
                    push_bounded(
                        &mut self.book_deltas,
                        BookDeltaPoint {
                            identity,
                            at_ns: source.received_at_ns,
                            outcome: *outcome,
                            price: *price,
                            quantity_delta: *quantity_delta,
                        },
                        MAX_TRADE_POINTS,
                    );
                }
                self.observe_exact_book(book, source.received_at_ns);
                self.kalshi_stream_valid = true;
                true
            }
            _ => false,
        }
    }

    #[must_use]
    pub fn evaluate(
        &mut self,
        market: &CausalMarketState,
        contract_generation: u64,
        owned: Option<(Outcome, QuantityCenticontracts)>,
        price_tick: PriceMicros,
    ) -> LegTransition {
        if self.contract_generation != contract_generation {
            self.reset_contract(contract_generation);
        }
        self.prior_phase = self.phase;
        self.observe_sources(market);
        self.observe_book(market);

        let previous_was_owned = self.was_owned;
        self.was_owned = owned.is_some();
        if previous_was_owned && owned.is_none() {
            self.rearm_after_causal_cut_ns = Some(
                self.last_exit_causal_cut_ns
                    .max(self.last_owned_causal_cut_ns),
            );
            self.exit_pending = false;
            self.entry_emitted_transition = Some(self.transition_id);
            self.entry_emitted_ladder_fingerprint = None;
            self.entry_emitted_quantity = None;
            self.owned_origin_liquidation_notional_micros = None;
            self.tracked_owned_quantity = QuantityCenticontracts::ZERO;
            self.owned_has_progressed = false;
            self.peak_bid = None;
            self.peak_liquidation_notional_micros = None;
            self.peak_bid_at_ns = None;
            self.last_owned_causal_cut_ns = 0;
            self.owned_since_causal_cut_ns = 0;
            self.retained_external_entry_thesis = false;
        } else if !previous_was_owned && owned.is_some() {
            self.entry_emitted_quantity = None;
            self.owned_origin_liquidation_notional_micros = None;
            self.tracked_owned_quantity =
                owned.map_or(QuantityCenticontracts::ZERO, |(_, quantity)| quantity);
            self.owned_has_progressed = false;
            self.peak_bid = None;
            self.peak_liquidation_notional_micros = None;
            self.peak_bid_at_ns = None;
            let persisted_identity = market
                .account
                .owned_lifecycle
                .as_ref()
                .and_then(|lifecycle| lifecycle.structural_identity);
            let locally_emitted_entry_cut = persisted_identity.and_then(|identity| {
                self.locally_emitted_entries
                    .iter()
                    .rev()
                    .find(|local| {
                        local.contract_generation == identity.contract_generation
                            && local.leg_id == identity.leg_id
                            && local.transition_id == identity.transition_id
                            && local.causal_cut_ns == identity.entry_causal_cut_ns
                    })
                    .map(|local| local.causal_cut_ns)
            });
            let owned_causal_cut = locally_emitted_entry_cut.unwrap_or_else(|| {
                // A serialized `entry_causal_cut_ns` belongs to the previous
                // process's monotonic clock after restart. Preserve its durable
                // leg identity, but never compare that old timestamp with new
                // market events. Reconciliation provides the first truthful
                // current-process boundary instead.
                self.last_causal_event_ns
                    .max(market.account.reconciled_at_ns)
            });
            self.active_entry_basis = persisted_identity
                .map_or(StructuralEntryBasis::Unspecified, |identity| {
                    identity.entry_basis
                });
            if let Some(identity) = persisted_identity {
                // The private lifecycle is the durable authority after a fill
                // and across process restart. Hydrate its monotonic identity
                // before owned evaluation so `set_phase` cannot invent a new
                // leg merely because this controller instance began empty.
                self.leg_id = self.leg_id.max(identity.leg_id);
                self.transition_id = self.transition_id.max(identity.transition_id);
                if self.active_side != owned.map(|(side, _)| side) {
                    self.active_side = owned.map(|(side, _)| side);
                    self.phase = LegPhase::Advancement;
                    self.prior_phase = LegPhase::Advancement;
                    self.phase_causal_cut_ns = owned_causal_cut;
                }
            }
            self.owned_since_causal_cut_ns = owned_causal_cut;
        } else if owned.is_some() {
            self.rearm_after_causal_cut_ns = None;
        }

        if let Some((_, quantity)) = owned
            && quantity != self.tracked_owned_quantity
        {
            let prior_quantity = self.tracked_owned_quantity;
            let quantity_reduced = !prior_quantity.is_zero() && quantity < prior_quantity;
            self.tracked_owned_quantity = quantity;
            if quantity_reduced {
                // A filled reduction leaves a smaller residual of the same
                // causal leg. Preserve its per-contract structural origin and
                // high-water so an IOC partial fill or process restart cannot
                // turn the residual into a fresh position with no sell thesis.
                self.owned_origin_liquidation_notional_micros = self
                    .owned_origin_liquidation_notional_micros
                    .map(|value| scale_positive_raw(value, quantity.raw(), prior_quantity.raw()));
                self.peak_liquidation_notional_micros = self
                    .peak_liquidation_notional_micros
                    .map(|value| scale_positive_raw(value, quantity.raw(), prior_quantity.raw()));
            } else {
                // A larger reconciled quantity has never shared the old exact
                // liquidation walk. Keep the leg identity, but establish new
                // quantity-specific structural references from the live book.
                self.owned_origin_liquidation_notional_micros = None;
                self.owned_has_progressed = false;
                self.peak_bid = None;
                self.peak_liquidation_notional_micros = None;
                self.peak_bid_at_ns = None;
            }
        }

        let Some(current) = self.history.back().copied() else {
            return self.transition(
                LegAction::Observe,
                None,
                LegPhase::Quiet,
                LegMetrics::default(),
                vec!["required_source:kalshi_book_absent".to_owned()],
                0.0,
            );
        };
        if !self.ready() || !self.required_market_ready(market) {
            return self.transition(
                if owned.is_some() {
                    LegAction::Hold
                } else {
                    LegAction::Observe
                },
                owned.map(|(side, _)| side),
                self.phase,
                LegMetrics::default(),
                vec!["required_source:kalshi_ladder_incomplete_or_stale".to_owned()],
                0.0,
            );
        }

        let evidence_scale = structural_scale(&self.price_history, Outcome::Yes, price_tick);
        let evidence =
            self.asset_evidence(market, current.yes.liquidation_bid_raw(), evidence_scale);
        let yes = self.side_metrics(market, Outcome::Yes, &evidence, price_tick);
        let no = self.side_metrics(market, Outcome::No, &evidence, price_tick);

        if let Some((owned_side, quantity)) = owned {
            return self.evaluate_owned(market, current, owned_side, quantity, yes, no);
        }
        if self.rearm_after_causal_cut_ns.is_some_and(|required| {
            self.last_causal_event_ns <= required || market.account.reconciled_at_ns <= required
        }) {
            return self.transition(
                LegAction::Rearm,
                None,
                self.phase,
                LegMetrics::default(),
                vec!["rearm:awaiting_authoritative_flat_and_strictly_newer_public_cut".to_owned()],
                0.0,
            );
        }
        self.last_exit_ladder_fingerprint = None;
        self.evaluate_flat(market, current, market.now_ns, yes, no)
    }

    /// Release a structural entry identity that never reached the serial
    /// owner. Temporary private-account unavailability or a mutation-boundary
    /// race must not permanently consume the causal transition.
    pub fn defer_unsubmitted_entry(&mut self, transition: &LegTransition) {
        if transition.action == LegAction::Enter
            && transition.contract_generation == self.contract_generation
            && transition.leg_id == self.leg_id
            && transition.transition_id == self.transition_id
            && self.entry_emitted_transition == Some(transition.transition_id)
        {
            self.entry_emitted_transition = None;
            self.entry_emitted_ladder_fingerprint = None;
            self.entry_emitted_quantity = None;
        }
    }

    /// Bind the exact quantity selected by execution arithmetic to the
    /// already-emitted structural entry. Subsequent book versions may retry
    /// that IOC only when the acquisition prefix needed by this quantity
    /// changes; unrelated deeper levels cannot manufacture a new intent.
    pub fn bind_entry_quantity(
        &mut self,
        transition: &LegTransition,
        book: &bot_domain::ExecutableBook,
        quantity: QuantityCenticontracts,
    ) {
        if transition.is_entry()
            && transition.contract_generation == self.contract_generation
            && transition.leg_id == self.leg_id
            && transition.transition_id == self.transition_id
            && self.entry_emitted_transition == Some(transition.transition_id)
            && !quantity.is_zero()
            && let Some(side) = transition.side
        {
            self.entry_emitted_quantity = Some(quantity);
            self.entry_emitted_ladder_fingerprint =
                Some(ladder_fingerprint(&book.buy_levels(side), Some(quantity)));
        }
    }

    /// Release a structural exit identity that never reached the serial
    /// execution owner. A temporary private-account race must not turn a
    /// valid exhaustion/reversal into a permanently consumed sale intent.
    pub fn defer_unsubmitted_exit(&mut self, transition: &LegTransition) {
        if transition.is_exit()
            && transition.contract_generation == self.contract_generation
            && transition.leg_id == self.leg_id
            && transition.transition_id == self.transition_id
            && self.exit_pending
        {
            self.exit_pending = false;
            self.last_exit_ladder_fingerprint = None;
        }
    }

    fn remember_trade(&mut self, identity: &str) -> bool {
        if !self.seen_trade_ids.insert(identity.to_owned()) {
            return false;
        }
        self.seen_trade_order.push_back(identity.to_owned());
        if self.seen_trade_order.len() > MAX_TRADE_POINTS.saturating_mul(4)
            && let Some(oldest) = self.seen_trade_order.pop_front()
        {
            self.seen_trade_ids.remove(&oldest);
        }
        true
    }

    fn reset_kalshi_path_epoch(&mut self) {
        self.kalshi_path_epoch = self.kalshi_path_epoch.saturating_add(1);
        self.history.clear();
        self.price_history.clear();
        self.kalshi_trades.clear();
        self.book_deltas.clear();
        self.kalshi_stream_valid = false;
        self.entry_emitted_transition = None;
        self.entry_emitted_ladder_fingerprint = None;
        self.entry_emitted_quantity = None;
        if !self.was_owned {
            self.active_side = None;
            self.active_entry_basis = StructuralEntryBasis::Unspecified;
            self.retained_external_entry_thesis = false;
            self.phase = LegPhase::Quiet;
            self.prior_phase = LegPhase::Quiet;
            self.phase_causal_cut_ns = 0;
            self.owned_origin_liquidation_notional_micros = None;
            self.tracked_owned_quantity = QuantityCenticontracts::ZERO;
            self.owned_has_progressed = false;
            self.peak_bid = None;
            self.peak_liquidation_notional_micros = None;
            self.peak_bid_at_ns = None;
            self.exit_pending = false;
            self.last_exit_ladder_fingerprint = None;
            self.last_exit_causal_cut_ns = 0;
            self.owned_since_causal_cut_ns = 0;
        }
    }

    fn observe_sources(&mut self, market: &CausalMarketState) {
        if self.reference_source_id.as_ref().is_some_and(|source_id| {
            market.sources.get(source_id).is_none_or(|source| {
                source.asset != self.asset || source.status != SourceStatus::Ready
            }) || market.now_ns.saturating_sub(self.reference_received_ns)
                > self.reference_max_age_ns
        }) {
            self.reference_source_id = None;
            self.reference_level = None;
            self.prior_reference_level = None;
            self.reference_received_ns = 0;
        }
        if self.basis_source_id.as_ref().is_some_and(|source_id| {
            market.sources.get(source_id).is_none_or(|source| {
                source.asset != self.asset || source.status != SourceStatus::Ready
            }) || market.now_ns.saturating_sub(self.basis_received_ns) > self.reference_max_age_ns
        }) {
            self.basis_source_id = None;
            self.basis_level = None;
            self.prior_basis_level = None;
            self.basis_received_ns = 0;
        }
        let removed_sources = self
            .venues
            .keys()
            .chain(self.external_trades.keys())
            .chain(self.external_books.keys())
            .filter(|source_id| !market.sources.contains_key(*source_id))
            .cloned()
            .collect::<BTreeSet<_>>();
        for source_id in removed_sources {
            self.reset_external_source_epoch(&source_id);
        }
        let unavailable_sources = market
            .sources
            .values()
            .filter(|source| source.asset != self.asset || source.status != SourceStatus::Ready)
            .map(|source| source.source_id.clone())
            .collect::<Vec<_>>();
        for source_id in unavailable_sources {
            // A fault/stale status is an explicit causal epoch boundary. Keep
            // the source absent until a fresh observation establishes a new
            // baseline; never difference its recovery against a pre-outage
            // quote, flow run, or book-pressure history.
            self.reset_external_source_epoch(&source_id);
        }
        let kalshi_yes_bid_raw = side_book(&market.kalshi_book, Outcome::Yes).liquidation_bid_raw();
        for source in market.sources.values() {
            if source.status != SourceStatus::Ready || source.asset != self.asset {
                continue;
            }
            match &source.value {
                SourceValue::Spot { price, .. }
                    if source.source_id.contains("usdt-usd-basis")
                        && price.is_finite()
                        && *price > 0.0 =>
                {
                    if self.basis_received_ns != source.received_at_ns {
                        if self.basis_source_id.as_deref() != Some(source.source_id.as_str()) {
                            self.basis_level = None;
                            self.prior_basis_level = None;
                        }
                        self.basis_source_id = Some(source.source_id.clone());
                        self.prior_basis_level = self.basis_level;
                        self.basis_level = Some(*price);
                        self.basis_received_ns = source.received_at_ns;
                        self.last_causal_event_ns =
                            self.last_causal_event_ns.max(source.received_at_ns);
                    }
                }
                SourceValue::ExternalBook {
                    price,
                    bid,
                    ask,
                    bid_quantity,
                    ask_quantity,
                    ..
                } if is_directional_public_source(&source.source_id) => {
                    self.observe_venue(
                        &source.source_id,
                        source.version,
                        source.source_time_ms,
                        source.received_at_ns,
                        *price,
                        *bid,
                        *ask,
                        *bid_quantity,
                        *ask_quantity,
                        true,
                        kalshi_yes_bid_raw,
                    );
                }
                SourceValue::Spot {
                    price,
                    bid,
                    ask,
                    signed_flow,
                } if matches!(source.source_id.as_str(), "coinbase-spot" | "kraken-spot") => {
                    self.observe_venue(
                        &source.source_id,
                        source.version,
                        source.source_time_ms,
                        source.received_at_ns,
                        *price,
                        *bid,
                        *ask,
                        None,
                        None,
                        false,
                        kalshi_yes_bid_raw,
                    );
                    if *signed_flow != 0.0 && signed_flow.is_finite() {
                        let identity = format!("{}:embedded:{}", source.source_id, source.version);
                        if self.remember_trade(&identity) {
                            push_bounded(
                                self.external_trades
                                    .entry(source.source_id.clone())
                                    .or_insert_with(|| {
                                        VecDeque::with_capacity(MAX_EXTERNAL_TRADES_PER_SOURCE)
                                    }),
                                ExternalTradePoint {
                                    identity,
                                    at_ns: source.received_at_ns,
                                    source_time_ms: source.source_time_ms,
                                    price: *price,
                                    signed_quantity: *signed_flow,
                                },
                                MAX_EXTERNAL_TRADES_PER_SOURCE,
                            );
                        }
                    }
                }
                SourceValue::Reference {
                    value,
                    official: true,
                    ..
                } if value.is_finite() && *value > 0.0 => {
                    if self.reference_received_ns != source.received_at_ns {
                        if self.reference_source_id.as_deref() != Some(source.source_id.as_str()) {
                            self.reference_level = None;
                            self.prior_reference_level = None;
                        }
                        self.reference_source_id = Some(source.source_id.clone());
                        self.prior_reference_level = self.reference_level;
                        self.reference_level = Some(*value);
                        self.reference_received_ns = source.received_at_ns;
                        self.last_causal_event_ns =
                            self.last_causal_event_ns.max(source.received_at_ns);
                    }
                }
                SourceValue::Route {
                    best_margin: quoted_rate,
                    ..
                } if self.asset == Asset::Sol && quoted_rate.is_finite() && *quoted_rate > 0.0 => {
                    // The current Jupiter producers place their directly
                    // observed SOL/USDC quote rate in `best_margin`. Treat the
                    // rate as a price observation; route capacity and impact
                    // remain separate non-directional specialist context.
                    self.observe_venue(
                        &source.source_id,
                        source.version,
                        source.source_time_ms,
                        source.received_at_ns,
                        *quoted_rate,
                        None,
                        None,
                        None,
                        None,
                        false,
                        kalshi_yes_bid_raw,
                    );
                }
                _ => {}
            }
        }
    }

    fn observe_venue(
        &mut self,
        source_id: &str,
        version: u64,
        source_time_ms: Option<i64>,
        received_ns: u64,
        price: f64,
        bid: Option<f64>,
        ask: Option<f64>,
        bid_quantity: Option<f64>,
        ask_quantity: Option<f64>,
        replace_book: bool,
        kalshi_yes_bid_raw: Option<i64>,
    ) -> bool {
        if !price.is_finite() || price <= 0.0 {
            return false;
        }
        let new_source_epoch = self.venues.get(source_id).is_some_and(|venue| {
            received_ns > venue.last_received_ns
                && (version <= venue.last_version
                    || received_ns.saturating_sub(venue.last_received_ns)
                        > self.external_max_age_ns)
        });
        if new_source_epoch {
            self.reset_external_source_epoch(source_id);
        }
        let venue = self.venues.entry(source_id.to_owned()).or_default();
        if received_ns < venue.last_received_ns
            || (received_ns == venue.last_received_ns && version <= venue.last_version)
        {
            return false;
        }
        let return_value = venue.last_price.map_or(0.0, |previous| {
            if previous > 0.0 {
                (price / previous).ln()
            } else {
                0.0
            }
        });
        if replace_book {
            venue.last_book_move = coherent_log_move(venue.last_bid, bid, venue.last_ask, ask);
            venue.last_bid = bid;
            venue.last_ask = ask;
            venue.bid_quantity_change = bid_quantity
                .zip(venue.bid_quantity)
                .map(|(current, previous)| current - previous)
                .filter(|change| change.is_finite());
            venue.ask_quantity_change = ask_quantity
                .zip(venue.ask_quantity)
                .map(|(current, previous)| current - previous)
                .filter(|change| change.is_finite());
            venue.bid_quantity = bid_quantity;
            venue.ask_quantity = ask_quantity;
        }
        venue.last_version = version;
        venue.last_received_ns = received_ns;
        venue.last_source_time_ms = source_time_ms;
        venue.last_price = Some(price);
        if return_value.is_finite() && return_value != 0.0 {
            venue.last_price_change_ns = received_ns;
            push_bounded(
                &mut venue.returns,
                VenueReturnPoint {
                    at_ns: received_ns,
                    value: return_value,
                    kalshi_yes_bid_raw,
                },
                MAX_VENUE_RETURNS,
            );
        }
        self.last_causal_event_ns = self.last_causal_event_ns.max(received_ns);
        true
    }

    fn reset_external_source_epoch(&mut self, source_id: &str) {
        self.venues.remove(source_id);
        self.external_books.remove(source_id);
        let Some(trades) = self.external_trades.remove(source_id) else {
            return;
        };
        for trade in trades {
            self.seen_trade_ids.remove(&trade.identity);
        }
        self.seen_trade_order
            .retain(|identity| self.seen_trade_ids.contains(identity));
    }

    fn record_external_book_event(&mut self, source_id: &str, version: u64, at_ns: u64) {
        let (coherent_price_return, pressure) =
            self.venues.get(source_id).map_or((0.0, None), |venue| {
                let pressure = venue
                    .bid_quantity_change
                    .zip(venue.ask_quantity_change)
                    .and_then(|(bid_change, ask_change)| {
                        let total = bid_change.abs() + ask_change.abs();
                        (total > 0.0 && total.is_finite())
                            .then_some(((bid_change - ask_change) / total).clamp(-1.0, 1.0))
                    });
                (venue.last_book_move, pressure)
            });
        push_bounded(
            self.external_books
                .entry(source_id.to_owned())
                .or_insert_with(|| VecDeque::with_capacity(MAX_EXTERNAL_BOOK_EVENTS_PER_SOURCE)),
            ExternalBookPoint {
                identity: format!("{source_id}:book:{version}"),
                at_ns,
                coherent_price_return,
                pressure,
            },
            MAX_EXTERNAL_BOOK_EVENTS_PER_SOURCE,
        );
    }

    fn observe_book(&mut self, market: &CausalMarketState) {
        let Some(source) = market.sources.get("kalshi-active-market") else {
            return;
        };
        if source.status != SourceStatus::Ready
            || market.now_ns.saturating_sub(source.received_at_ns) > self.market_max_age_ns
        {
            return;
        }
        if self
            .history
            .back()
            .is_some_and(|point| point.version == market.kalshi_book.version)
        {
            return;
        }
        self.observe_exact_book(&market.kalshi_book, source.received_at_ns);
        self.kalshi_stream_valid = true;
    }

    fn observe_exact_book(&mut self, book: &bot_domain::ExecutableBook, at_ns: u64) {
        if self
            .history
            .back()
            .is_some_and(|point| point.version == book.version)
        {
            return;
        }
        let yes = side_book(book, Outcome::Yes);
        let no = side_book(book, Outcome::No);
        let point = BookPoint {
            at_ns,
            version: book.version,
            yes,
            no,
        };
        let top_price_changed = self.price_history.back().is_none_or(|previous| {
            previous.yes.bid != yes.bid
                || previous.yes.ask != yes.ask
                || previous.no.bid != no.bid
                || previous.no.ask != no.ask
        });
        push_bounded(&mut self.history, point, MAX_BOOK_POINTS);
        if top_price_changed {
            push_bounded(&mut self.price_history, point, MAX_BOOK_POINTS);
        }
        self.last_causal_event_ns = self.last_causal_event_ns.max(at_ns);
    }

    fn assess_entry(
        &self,
        side: Outcome,
        metrics: &LegMetrics,
        now_ns: u64,
        rearm_cut: Option<u64>,
    ) -> EntryAssessment {
        let is_new_enough = |at_ns: u64| {
            at_ns <= now_ns
                && now_ns.saturating_sub(at_ns) <= self.market_max_age_ns
                && rearm_cut.is_none_or(|cut| at_ns > cut)
        };
        let latest_directional_step = latest_directional_step_ns(&self.price_history, side, true)
            .filter(|at_ns| is_new_enough(*at_ns));
        let newer_directional_step = latest_directional_step.is_some();
        let fresh_supportive_trade_count = self
            .kalshi_trades
            .iter()
            .filter(|trade| is_new_enough(trade.at_ns) && kalshi_trade_direction(trade, side) > 0.0)
            .count();
        let latest_supportive_trade_ns = self
            .kalshi_trades
            .iter()
            .filter(|trade| is_new_enough(trade.at_ns) && kalshi_trade_direction(trade, side) > 0.0)
            .map(|trade| trade.at_ns)
            .max();
        let newer_supportive_trade = fresh_supportive_trade_count > 0;
        let latest_supportive_delta_ns = self
            .book_deltas
            .iter()
            .filter(|delta| {
                is_new_enough(delta.at_ns)
                    && ((delta.outcome == side && delta.quantity_delta > 0)
                        || (delta.outcome != side && delta.quantity_delta < 0))
            })
            .map(|delta| delta.at_ns)
            .max();
        let newer_supportive_delta = latest_supportive_delta_ns.is_some();
        let local_microstructure_support = metrics.kalshi_trade_flow > 0.0
            || metrics.kalshi_trade_impact > 0.0
            || metrics.depth_pressure > 0.0
            || metrics.replenishment_pressure > 0.0;
        let sustained_local_path = newer_directional_step
            && metrics.recent_advancing_steps >= 2
            && metrics.fast_bid_move_micros > 0
            && (metrics.medium_move_micros > 0 || metrics.acceleration_micros > 0);
        let confirmed_local_impulse = newer_directional_step
            && metrics.recent_advancing_steps >= 1
            && metrics.fast_move_micros > 0
            && local_microstructure_support;
        let trade_led_ignition = newer_supportive_trade
            && metrics.kalshi_trade_flow > 0.0
            && (fresh_supportive_trade_count >= 2
                || metrics.kalshi_trade_impact > 0.0
                || metrics.depth_pressure > 0.0
                || metrics.replenishment_pressure > 0.0);
        let depth_led_ignition = newer_supportive_delta
            && (metrics.depth_pressure > 0.0 || metrics.replenishment_pressure > 0.0)
            && metrics.fast_bid_move_micros >= 0;

        let latest_external_structure_ns = latest_structured_provider_lead_at_after(
            &metrics.provider_contributions,
            rearm_cut.unwrap_or(0),
            now_ns,
            self.external_max_age_ns,
        );
        let structured_external_leader = latest_external_structure_ns.is_some();
        let adaptive_floor = adaptive_floor(metrics);
        let blended_external_support = (metrics.external_impulse
            + 0.65 * metrics.external_trade_flow
            + 0.35 * metrics.external_book_pressure)
            .max(0.0);
        // The blended view describes cross-provider agreement and
        // disagreement, but it must not become a soft venue quorum. Once one
        // provider family has a genuinely structured, fresh transition, use
        // that provider-specific measured strength as an alternative path.
        // Lagging venues remain visible in the blend and telemetry; they do
        // not erase an early leader merely by being more numerous.
        let structured_provider_support = strongest_structured_provider_support_at_after(
            &metrics.provider_contributions,
            rearm_cut.unwrap_or(0),
            now_ns,
            self.external_max_age_ns,
        );
        let external_support_micros =
            adaptive_floor * blended_external_support.max(structured_provider_support);
        let kalshi_contradiction_micros = (-(metrics.fast_move_micros as f64)
            - 0.55 * metrics.medium_move_micros as f64
            - 0.25 * metrics.slow_move_micros as f64)
            .max(0.0);
        let timely_external_lead = structured_external_leader
            && external_support_micros > 0.0
            && external_support_micros > kalshi_contradiction_micros;
        let completed_overshoot = metrics.completed_prior_run_steps >= 2
            && metrics.completed_prior_run_micros < 0
            && metrics.completed_prior_run_micros.unsigned_abs() as f64 >= adaptive_floor;
        let doge_overshoot_turn = self.asset == Asset::Doge
            && completed_overshoot
            && newer_directional_step
            && metrics.recent_advancing_steps >= 1
            && (local_microstructure_support || structured_external_leader);
        let sol_flow_transition = self.asset == Asset::Sol
            && metrics
                .provider_flow_transition_at_ns
                .is_some_and(is_new_enough)
            && metrics.provider_flow_flip > 0.0
            && metrics.external_trade_flow > 0.0
            && metrics.fast_move_micros >= 0
            && metrics.provider_contributions.iter().any(|provider| {
                provider.genuine_trade_flow > 0.0
                    && provider.recent_trade_count >= 2
                    && provider.trade_flow_received_at_ns
                        == metrics.provider_flow_transition_at_ns.unwrap_or_default()
            });
        let local_strength = (metrics.fast_bid_move_micros.max(0) as f64
            + 0.55 * metrics.medium_bid_move_micros.max(0) as f64
            + 0.25 * metrics.slow_bid_move_micros.max(0) as f64)
            / adaptive_floor.max(1.0)
            + [
                metrics.kalshi_trade_flow > 0.0,
                metrics.kalshi_trade_impact > 0.0,
                metrics.depth_pressure > 0.0,
                metrics.replenishment_pressure > 0.0,
            ]
            .into_iter()
            .filter(|supportive| *supportive)
            .count() as f64;
        let local = sustained_local_path
            || confirmed_local_impulse
            || trade_led_ignition
            || depth_led_ignition
            || doge_overshoot_turn;
        let external = timely_external_lead || sol_flow_transition;
        let local_structure_ns = latest_directional_step
            .into_iter()
            .chain(latest_supportive_trade_ns)
            .chain(latest_supportive_delta_ns)
            .max()
            .unwrap_or(0);
        EntryAssessment {
            local,
            external,
            local_strength,
            external_strength: (external_support_micros - kalshi_contradiction_micros)
                / adaptive_floor.max(1.0),
            latest_structure_ns: if local { local_structure_ns } else { 0 }.max(if external {
                latest_external_structure_ns.unwrap_or(0)
            } else {
                0
            }),
            btc_provider_lead: self.asset == Asset::Btc && timely_external_lead,
            doge_overshoot_turn,
            sol_flow_transition,
        }
    }

    fn evaluate_flat(
        &mut self,
        market: &CausalMarketState,
        current: BookPoint,
        now_ns: u64,
        yes: LegMetrics,
        no: LegMetrics,
    ) -> LegTransition {
        let rearm_cut = self.rearm_after_causal_cut_ns;
        let yes_assessment = if current.yes.ask.is_some() && !current.yes.ask_quantity.is_zero() {
            self.assess_entry(Outcome::Yes, &yes, now_ns, rearm_cut)
        } else {
            EntryAssessment::default()
        };
        let no_assessment = if current.no.ask.is_some() && !current.no.ask_quantity.is_zero() {
            self.assess_entry(Outcome::No, &no, now_ns, rearm_cut)
        } else {
            EntryAssessment::default()
        };
        let selected_side = if yes_assessment.eligible() != no_assessment.eligible() {
            Some(if yes_assessment.eligible() {
                Outcome::Yes
            } else {
                Outcome::No
            })
        } else if yes_assessment.eligible() {
            match yes_assessment
                .selection_strength()
                .total_cmp(&no_assessment.selection_strength())
            {
                std::cmp::Ordering::Greater => Some(Outcome::Yes),
                std::cmp::Ordering::Less => Some(Outcome::No),
                std::cmp::Ordering::Equal => {
                    match yes_assessment
                        .latest_structure_ns
                        .cmp(&no_assessment.latest_structure_ns)
                    {
                        std::cmp::Ordering::Greater => Some(Outcome::Yes),
                        std::cmp::Ordering::Less => Some(Outcome::No),
                        std::cmp::Ordering::Equal => self.active_side,
                    }
                }
            }
        } else if self.active_side.is_some() {
            self.active_side
        } else {
            match yes.evidence_micros.total_cmp(&no.evidence_micros) {
                std::cmp::Ordering::Greater => Some(Outcome::Yes),
                std::cmp::Ordering::Less => Some(Outcome::No),
                std::cmp::Ordering::Equal => None,
            }
        };
        let Some(side) = selected_side else {
            self.set_phase(None, LegPhase::Quiet);
            let mut causes = vec![if yes_assessment.eligible() {
                "feature_state:simultaneous_side_evidence_is_exactly_ambiguous".to_owned()
            } else {
                "feature_state:no_fresh_executable_leg_structure".to_owned()
            }];
            causes.push("telemetry_basis:canonical_yes_coordinate".to_owned());
            return self.transition(LegAction::Observe, None, LegPhase::Quiet, yes, causes, 0.0);
        };
        let (metrics, assessment) = if side == Outcome::Yes {
            (yes, yes_assessment)
        } else {
            (no, no_assessment)
        };
        let phase = if self.active_side == Some(side)
            && self.phase == LegPhase::Pullback
            && assessment.eligible()
            && assessment.latest_structure_ns > self.phase_causal_cut_ns
        {
            LegPhase::Resumption
        } else if assessment.eligible() {
            if self.active_side == Some(side) {
                if assessment.latest_structure_ns > self.phase_causal_cut_ns {
                    LegPhase::Advancement
                } else {
                    self.phase
                }
            } else {
                LegPhase::Ignition
            }
        } else if self.active_side == Some(side) && metrics.fast_move_micros < 0 {
            LegPhase::Pullback
        } else {
            LegPhase::Quiet
        };

        if phase == LegPhase::Quiet {
            self.set_phase(None, phase);
            return self.transition(
                LegAction::Observe,
                None,
                phase,
                metrics,
                vec!["feature_state:no_fresh_executable_leg_structure".to_owned()],
                0.0,
            );
        }

        if phase == LegPhase::Pullback {
            if self.phase != phase {
                self.set_phase(Some(side), phase);
            }
            return self.transition(
                LegAction::Observe,
                Some(side),
                phase,
                metrics,
                vec!["feature_state:pullback_requires_newer_resumption_before_entry".to_owned()],
                0.0,
            );
        }

        let phase_changed = self.active_side != Some(side) || self.phase != phase;
        if phase_changed {
            self.set_phase(Some(side), phase);
            self.phase_causal_cut_ns = assessment.latest_structure_ns;
        } else if assessment.latest_structure_ns > self.phase_causal_cut_ns {
            // A live IOC can miss even while the causal leg remains intact.
            // A strictly newer supportive trade, ordered depth change, price
            // impulse, or provider lead is a new transition and therefore gets
            // one new intent even when the displayed ask is numerically
            // unchanged. Replaying the same event cannot advance this cut.
            self.transition_id = self.transition_id.saturating_add(1);
            self.phase_causal_cut_ns = assessment.latest_structure_ns;
        }
        let fingerprint_quantity = (self.entry_emitted_transition == Some(self.transition_id))
            .then_some(self.entry_emitted_quantity)
            .flatten();
        let acquisition_ladder_fingerprint =
            ladder_fingerprint(&market.kalshi_book.buy_levels(side), fingerprint_quantity);
        let capacity_changed =
            self.entry_emitted_ladder_fingerprint != Some(acquisition_ladder_fingerprint);
        let may_emit = self.entry_emitted_transition != Some(self.transition_id)
            || (matches!(
                phase,
                LegPhase::Ignition | LegPhase::Advancement | LegPhase::Resumption
            ) && capacity_changed);
        if may_emit {
            let existing_causal_cut_ns = self
                .locally_emitted_entries
                .iter()
                .rev()
                .find(|local| {
                    local.contract_generation == self.contract_generation
                        && local.leg_id == self.leg_id
                        && local.transition_id == self.transition_id
                })
                .map(|local| local.causal_cut_ns);
            self.active_entry_basis = match (assessment.local, assessment.external) {
                (true, true) => StructuralEntryBasis::KalshiAndExternal,
                (true, false) => StructuralEntryBasis::KalshiLocal,
                (false, true) => StructuralEntryBasis::ExternalLead,
                (false, false) => StructuralEntryBasis::Unspecified,
            };
            self.retained_external_entry_thesis = assessment.external;
            if self.entry_emitted_transition == Some(self.transition_id) {
                self.transition_id = self.transition_id.saturating_add(1);
            }
            self.entry_emitted_transition = Some(self.transition_id);
            self.entry_emitted_ladder_fingerprint = Some(acquisition_ladder_fingerprint);
            self.entry_emitted_quantity = None;
            // Releasing an intent that never crossed the serial owner keeps
            // the identity of the original causal event. Unrelated later
            // depth can advance the market receive clock without becoming a
            // new strategy transition.
            let causal_cut_ns = existing_causal_cut_ns
                .unwrap_or_else(|| self.last_causal_event_ns.max(current.at_ns));
            let local_identity = LocalEntryIdentity {
                contract_generation: self.contract_generation,
                leg_id: self.leg_id,
                transition_id: self.transition_id,
                causal_cut_ns,
            };
            if self.locally_emitted_entries.back() != Some(&local_identity) {
                self.locally_emitted_entries.push_back(local_identity);
                if self.locally_emitted_entries.len() > MAX_LOCAL_ENTRY_IDENTITIES {
                    self.locally_emitted_entries.pop_front();
                }
            }
            // Exact entry quantity is not known inside signal authority. The
            // first owned evaluation establishes a quantity-walked executable
            // liquidation high-water rather than seeding it from top-of-book.
            self.peak_bid = None;
            self.peak_liquidation_notional_micros = None;
            self.peak_bid_at_ns = None;
            let urgency = assessment
                .local_strength
                .max(assessment.external_strength)
                .clamp(0.0, 8.0);
            let mut causes = transition_causes(&metrics, "strategy_transition:enter_emerging_leg");
            if assessment.local {
                causes.push("entry_basis:fresh_kalshi_path_and_microstructure".to_owned());
            }
            if assessment.external {
                causes.push("entry_basis:structured_provider_lead_before_contradiction".to_owned());
            }
            if assessment.btc_provider_lead {
                causes.push("btc_evidence:provider_specific_early_lead".to_owned());
            }
            if assessment.doge_overshoot_turn {
                causes.push("doge_evidence:completed_overshoot_then_supported_turn".to_owned());
            }
            if assessment.sol_flow_transition {
                causes.push("sol_evidence:persistent_provider_flow_flip".to_owned());
            }
            let mut transition = self.transition(
                LegAction::Enter,
                Some(side),
                phase,
                metrics,
                causes,
                urgency,
            );
            transition.causal_cut_ns = causal_cut_ns;
            return transition;
        }
        self.transition(
            LegAction::Observe,
            Some(side),
            phase,
            metrics,
            vec!["order_intent:transition_already_emitted".to_owned()],
            0.0,
        )
    }

    fn evaluate_owned(
        &mut self,
        market: &CausalMarketState,
        current: BookPoint,
        owned_side: Outcome,
        owned_quantity: QuantityCenticontracts,
        yes: LegMetrics,
        no: LegMetrics,
    ) -> LegTransition {
        let (mut metrics, opposite) = match owned_side {
            Outcome::Yes => (yes, no),
            Outcome::No => (no, yes),
        };
        let book = current.side(owned_side);
        self.last_owned_causal_cut_ns =
            self.last_owned_causal_cut_ns.max(self.last_causal_event_ns);
        if self.active_side != Some(owned_side) {
            self.set_phase(Some(owned_side), LegPhase::Advancement);
        }
        if let Some(owned) = market.account.owned_lifecycle.as_ref().filter(|owned| {
            owned.side.outcome() == Some(owned_side) && owned.quantity == owned_quantity
        }) {
            if let Some(identity) = owned.structural_identity
                && identity.entry_basis != StructuralEntryBasis::Unspecified
            {
                self.active_entry_basis = identity.entry_basis;
            }
            if self.owned_origin_liquidation_notional_micros.is_none()
                && owned.origin_liquidation_notional.raw() > 0
            {
                self.owned_origin_liquidation_notional_micros =
                    Some(owned.origin_liquidation_notional.raw());
            }
            if self.peak_liquidation_notional_micros.is_none()
                && owned.peak_liquidation_notional.raw() > 0
            {
                self.peak_liquidation_notional_micros = Some(owned.peak_liquidation_notional.raw());
            }
            if self.peak_bid.is_none() && owned.peak_executable_bid.raw() > 0 {
                self.peak_bid = Some(owned.peak_executable_bid);
            }
            self.owned_has_progressed |= owned.owned_leg_has_progressed;
        }
        let executable_liquidation =
            quantity_walked_liquidation(&market.kalshi_book, owned_side, owned_quantity);
        // A process-monotonic timestamp cannot be persisted across restart,
        // but the owner's exact quantity-walked high-water can. Comparing that
        // durable notional with the first current executable walk is itself a
        // truthful structural observation; it must not be hidden behind an
        // extra post-restart tick or timer before reduction becomes possible.
        let durable_highwater_retreat = self.peak_bid_at_ns.is_none()
            && self
                .peak_liquidation_notional_micros
                .zip(executable_liquidation)
                .is_some_and(|(peak, current)| peak > current.notional_micros);
        if durable_highwater_retreat {
            self.peak_bid_at_ns = Some(current.at_ns);
        }
        let executable_bid = executable_liquidation.map(|walk| walk.limit);
        if let Some(walk) = executable_liquidation {
            let origin = *self
                .owned_origin_liquidation_notional_micros
                .get_or_insert(walk.notional_micros);
            if walk.notional_micros > origin {
                self.owned_has_progressed = true;
            }
            if self
                .peak_liquidation_notional_micros
                .is_none_or(|peak| walk.notional_micros > peak)
            {
                self.peak_bid = Some(walk.limit);
                self.peak_liquidation_notional_micros = Some(walk.notional_micros);
                // This cut belongs to the exact full-book state that made the
                // owned quantity's total executable liquidation notional reach
                // a new high-water. A deeper level can improve proceeds even
                // when top price and the worst walked limit are unchanged.
                self.peak_bid_at_ns = Some(current.at_ns);
            }
        }

        let adaptive_floor = adaptive_floor(&metrics);
        let retreat = self
            .peak_liquidation_notional_micros
            .zip(executable_liquidation)
            .map_or(0.0, |(peak, current)| {
                peak.saturating_sub(current.notional_micros).max(0) as f64 * 100.0
                    / owned_quantity.raw().max(1) as f64
            });
        let origin_retreat = self
            .owned_origin_liquidation_notional_micros
            .zip(executable_liquidation)
            .map_or(0.0, |(origin, current)| {
                origin.saturating_sub(current.notional_micros).max(0) as f64 * 100.0
                    / owned_quantity.raw().max(1) as f64
            });
        metrics.current_liquidation_limit = executable_liquidation.map(|walk| walk.limit);
        metrics.current_liquidation_average_price =
            executable_liquidation.map(|walk| walk.average_price);
        metrics.current_liquidation_notional_micros =
            executable_liquidation.map(|walk| walk.notional_micros);
        metrics.peak_liquidation_limit = self.peak_bid;
        metrics.peak_liquidation_notional_micros = self.peak_liquidation_notional_micros;
        metrics.peak_liquidation_average_price = self
            .peak_liquidation_notional_micros
            .and_then(|notional| {
                i64::try_from(
                    i128::from(notional).saturating_mul(100)
                        / i128::from(owned_quantity.raw().max(1)),
                )
                .ok()
            })
            .map(PriceMicros::from_raw);
        if let Some(peak_at_ns) = self.peak_bid_at_ns {
            let post_peak_trade_count = self
                .kalshi_trades
                .iter()
                .filter(|trade| trade.at_ns > peak_at_ns)
                .count();
            let post_peak_delta_count = self
                .book_deltas
                .iter()
                .filter(|delta| delta.at_ns > peak_at_ns)
                .count();
            let post_peak_price_count = self
                .price_history
                .iter()
                .filter(|point| point.at_ns > peak_at_ns)
                .count();
            let (post_peak_external_evidence, post_peak_external_event_count) =
                external_evidence_after(
                    &self.venues,
                    &self.external_trades,
                    &self.external_books,
                    owned_side,
                    peak_at_ns,
                    market.now_ns,
                    self.external_max_age_ns,
                );
            let post_peak_adverse_trade_event_count = adverse_kalshi_trade_count_after(
                &self.kalshi_trades,
                owned_side,
                peak_at_ns,
                market.now_ns,
                self.market_max_age_ns,
            );
            let post_peak_adverse_depth_event_count = adverse_book_delta_count_after(
                &self.book_deltas,
                owned_side,
                peak_at_ns,
                market.now_ns,
                self.market_max_age_ns,
            );
            let post_peak_adverse_external_event_count = adverse_external_event_count_after(
                &self.venues,
                &self.external_trades,
                &self.external_books,
                owned_side,
                peak_at_ns,
                market.now_ns,
                self.external_max_age_ns,
            );
            let post_peak_adverse_provider_family_count = structured_provider_family_count_at_after(
                &opposite.provider_contributions,
                peak_at_ns,
                market.now_ns,
                self.external_max_age_ns,
            );
            let post_peak_path = path_change_after(&self.price_history, owned_side, peak_at_ns);
            let post_peak_kalshi_trade_flow = kalshi_trade_flow_after(
                &self.kalshi_trades,
                owned_side,
                market.now_ns,
                self.market_max_age_ns,
                peak_at_ns,
            );
            let post_peak_depth_pressure = book_delta_pressure_after(
                &self.book_deltas,
                owned_side,
                book.liquidation_bid_raw().unwrap_or_default(),
                metrics.noise_scale_micros,
                market.now_ns,
                self.market_max_age_ns,
                peak_at_ns,
            );
            let post_peak_depth_adverse =
                post_peak_delta_count > 0 && post_peak_depth_pressure < 0.0;
            let newer_reference =
                (self.reference_received_ns > peak_at_ns).then_some(metrics.reference_impulse);
            let adverse_channels = [
                (post_peak_trade_count > 0 && post_peak_kalshi_trade_flow < 0.0),
                post_peak_depth_adverse,
                (post_peak_price_count > 0 && post_peak_path.move_micros < 0),
                (post_peak_external_event_count > 0 && post_peak_external_evidence < 0.0),
                newer_reference.is_some_and(|value| value < 0.0),
            ]
            .into_iter()
            .filter(|adverse| *adverse)
            .count();
            metrics.post_peak_kalshi_trade_flow = post_peak_kalshi_trade_flow;
            metrics.post_peak_depth_pressure = post_peak_depth_pressure;
            metrics.post_peak_path_move_micros = post_peak_path.move_micros;
            metrics.post_peak_external_evidence = post_peak_external_evidence;
            metrics.post_peak_adverse_channels = adverse_channels;
            metrics.post_peak_event_count = post_peak_trade_count
                .saturating_add(post_peak_delta_count)
                .saturating_add(post_peak_price_count)
                .saturating_add(post_peak_external_event_count)
                .saturating_add(usize::from(newer_reference.is_some()));
            metrics.post_peak_trade_event_count = post_peak_trade_count;
            metrics.post_peak_depth_event_count = post_peak_delta_count;
            metrics.post_peak_price_event_count = post_peak_price_count;
            metrics.post_peak_external_event_count = post_peak_external_event_count;
            metrics.post_peak_adverse_trade_event_count = post_peak_adverse_trade_event_count;
            metrics.post_peak_adverse_depth_event_count = post_peak_adverse_depth_event_count;
            metrics.post_peak_adverse_external_event_count = post_peak_adverse_external_event_count;
            metrics.post_peak_adverse_provider_family_count =
                post_peak_adverse_provider_family_count;
            metrics.peak_bid_at_ns = Some(peak_at_ns);
        }
        let owned_cut = self.owned_since_causal_cut_ns;
        let newer_owned_retreat =
            latest_directional_step_ns(&self.price_history, owned_side, false).is_some_and(
                |at_ns| {
                    event_is_fresh_after(at_ns, owned_cut, market.now_ns, self.market_max_age_ns)
                },
            );
        let newer_opposite_advance =
            latest_directional_step_ns(&self.price_history, owned_side.opposite(), true)
                .is_some_and(|at_ns| {
                    event_is_fresh_after(at_ns, owned_cut, market.now_ns, self.market_max_age_ns)
                });
        let owned_trade_flow = kalshi_trade_flow_after(
            &self.kalshi_trades,
            owned_side,
            market.now_ns,
            self.market_max_age_ns,
            owned_cut,
        );
        let owned_depth_pressure = book_delta_pressure_after(
            &self.book_deltas,
            owned_side,
            book.liquidation_bid_raw().unwrap_or_default(),
            metrics.noise_scale_micros,
            market.now_ns,
            self.market_max_age_ns,
            owned_cut,
        );
        let (owned_external_evidence, owned_external_event_count) = external_evidence_after(
            &self.venues,
            &self.external_trades,
            &self.external_books,
            owned_side,
            owned_cut,
            market.now_ns,
            self.external_max_age_ns,
        );
        let opposite_provider_lead_ns = latest_structured_provider_lead_at_after(
            &opposite.provider_contributions,
            owned_cut,
            market.now_ns,
            self.external_max_age_ns,
        );
        let opposite_provider_support = strongest_structured_provider_support_at_after(
            &opposite.provider_contributions,
            owned_cut,
            market.now_ns,
            self.external_max_age_ns,
        );
        let opposite_provider_family_count = structured_provider_family_count_at_after(
            &opposite.provider_contributions,
            owned_cut,
            market.now_ns,
            self.external_max_age_ns,
        );
        let provider_reversed =
            opposite_provider_lead_ns.is_some() && opposite_provider_support > 0.0;
        let owned_external_adverse =
            owned_external_event_count > 0 && owned_external_evidence < 0.0;
        let newer_reference_adverse =
            self.reference_received_ns > owned_cut && metrics.reference_impulse < 0.0;
        let provider_reversal_broad =
            provider_reversed && owned_external_adverse && opposite_provider_family_count >= 2;
        let provider_reversal_locally_corroborated = provider_reversed
            && (newer_owned_retreat
                || owned_trade_flow < 0.0
                || owned_depth_pressure < 0.0
                || newer_reference_adverse);
        let corroborated_provider_reversal =
            provider_reversal_broad || provider_reversal_locally_corroborated;
        let newer_owned_adverse_channels = [
            owned_trade_flow < 0.0,
            owned_depth_pressure < 0.0,
            owned_external_adverse,
            newer_reference_adverse,
        ]
        .into_iter()
        .filter(|adverse| *adverse)
        .count();
        let newer_owned_adverse = newer_owned_retreat
            || newer_owned_adverse_channels >= 2
            || corroborated_provider_reversal;
        let sustained_adverse_path = metrics.recent_retreat_steps >= 2
            && newer_owned_retreat
            && metrics.fast_bid_move_micros < 0
            && metrics.fast_move_micros < 0;
        let pure_external_lead = self.active_entry_basis == StructuralEntryBasis::ExternalLead;
        // Missing or stale entry evidence never authorizes a sale. More
        // importantly, one initially lagging Kalshi tick cannot by itself
        // disprove a thesis whose causal basis was an external leader. A
        // sustained retreat materially beyond the observed executable scale
        // is different: the owned market has then produced its own causal
        // failed-entry evidence and must outrank the underlying thesis. A
        // structured opposite provider may also reverse without waiting for
        // lagging venues to turn the blended external score, but one raw
        // provider family cannot repeatedly manufacture a sale while the
        // executable contract path is unchanged. It needs either another
        // independent family or corroborating Kalshi/reference structure.
        let same_side_microstructure_support = owned_trade_flow > 0.0
            || owned_depth_pressure > 0.0
            || metrics.depth_pressure > 0.0
            || metrics.replenishment_pressure > 0.0;
        let retained_external_lead = pure_external_lead && self.retained_external_entry_thesis;
        let executable_path_invalidated = sustained_adverse_path
            && (retreat > adaptive_floor || origin_retreat > adaptive_floor)
            && !same_side_microstructure_support
            && (!retained_external_lead || newer_owned_adverse_channels > 0);
        let entry_basis_invalidated = executable_path_invalidated
            || newer_owned_adverse_channels >= 2
            || corroborated_provider_reversal;
        let supported_adverse_step = metrics.recent_retreat_steps >= 1
            && newer_owned_retreat
            && metrics.fast_bid_move_micros < 0
            && newer_owned_adverse_channels > 0;
        let corroborated_adverse = sustained_adverse_path
            || supported_adverse_step
            || newer_owned_adverse_channels >= 2
            || corroborated_provider_reversal;
        // Positive acceleration can merely mean that an adverse retreat is
        // slowing (for example -12 cents followed by -2 cents). The owned
        // path has not resumed until its executable movement is positive.
        let lost_advancement = metrics.fast_move_micros <= 0 && metrics.fast_bid_move_micros <= 0;
        let supported_retreat = retreat > adaptive_floor
            && lost_advancement
            && ((self.owned_has_progressed && sustained_adverse_path)
                || (supported_adverse_step && entry_basis_invalidated));
        let supported_liquidity_loss = self.peak_bid.is_some()
            && executable_bid.is_none()
            && corroborated_adverse
            && newer_owned_adverse
            && (self.owned_has_progressed || entry_basis_invalidated);
        // Entry-time evidence must not be recycled to manufacture a later
        // reversal. The supporting channel for a one-step opposite turn must
        // itself have arrived after the owned lifecycle's entry cut.
        let newer_opposite_support = owned_trade_flow < 0.0
            || owned_depth_pressure < 0.0
            || owned_external_adverse
            || (self.reference_received_ns > owned_cut && metrics.reference_impulse < 0.0);
        let sustained_opposite_path = opposite.recent_advancing_steps >= 2
            && newer_opposite_advance
            && opposite.fast_bid_move_micros > 0
            && opposite.medium_move_micros > 0;
        let supported_opposite_step = opposite.recent_advancing_steps >= 1
            && newer_opposite_advance
            && opposite.fast_move_micros > 0
            && newer_opposite_support;
        let timely_opposite_external_lead =
            !self.owned_has_progressed && corroborated_provider_reversal;
        let opposite_reversal = ((sustained_opposite_path || supported_opposite_step)
            && entry_basis_invalidated)
            || timely_opposite_external_lead;
        let failed_thesis = !self.owned_has_progressed
            && lost_advancement
            && newer_owned_adverse
            && entry_basis_invalidated
            && (supported_adverse_step || opposite_reversal || executable_path_invalidated);
        let advancement_stalled_after_peak = self.peak_bid_at_ns.is_some_and(|peak_at_ns| {
            metrics.post_peak_event_count > 0
                && latest_directional_step_ns(&self.price_history, owned_side, true)
                    .is_none_or(|advance_at_ns| advance_at_ns <= peak_at_ns)
        });
        let repeated_adverse_event_run = metrics.post_peak_adverse_channels >= 2
            || (metrics.post_peak_adverse_provider_family_count >= 2
                && metrics.post_peak_external_evidence < 0.0);
        let unprogressed_adverse_failure = !self.owned_has_progressed
            && retreat == 0.0
            && advancement_stalled_after_peak
            && repeated_adverse_event_run;
        let exhaustion_at_highwater = self.owned_has_progressed
            && retreat == 0.0
            && matches!(
                self.phase,
                LegPhase::Ignition | LegPhase::Advancement | LegPhase::Resumption
            )
            && advancement_stalled_after_peak
            && (metrics.post_peak_adverse_channels >= 2 || repeated_adverse_event_run);
        let exhausted_after_retreat = self.owned_has_progressed
            && retreat > 0.0
            && lost_advancement
            && (sustained_adverse_path
                || supported_adverse_step
                || metrics.post_peak_adverse_channels >= 2);
        let exhausted = exhaustion_at_highwater || exhausted_after_retreat;
        let recovered_structural_retreat =
            durable_highwater_retreat && self.owned_has_progressed && retreat > adaptive_floor;
        let recovered_failed_thesis = !self.owned_has_progressed
            && origin_retreat > adaptive_floor
            && entry_basis_invalidated;
        let should_exit = supported_retreat
            || supported_liquidity_loss
            || opposite_reversal
            || failed_thesis
            || exhausted
            || unprogressed_adverse_failure
            || recovered_structural_retreat
            || recovered_failed_thesis;

        // A submitted IOC may legitimately receive no fill. Retrying only
        // when the displayed book version changes can then strand ownership
        // even while newer adverse trades, depth events, path movement, or a
        // provider reversal confirms the same exit. Select the newest
        // directionally relevant event so each such event permits one retry,
        // while heartbeats and unrelated fresh quotes cannot create order
        // spam.
        let latest_adverse_path_ns =
            latest_directional_step_ns(&self.price_history, owned_side, false).filter(|at_ns| {
                event_is_fresh_after(
                    *at_ns,
                    self.last_exit_causal_cut_ns,
                    market.now_ns,
                    self.market_max_age_ns,
                )
            });
        let latest_adverse_trade_ns = self
            .kalshi_trades
            .iter()
            .filter(|trade| {
                event_is_fresh_after(
                    trade.at_ns,
                    self.last_exit_causal_cut_ns,
                    market.now_ns,
                    self.market_max_age_ns,
                ) && kalshi_trade_direction(trade, owned_side) < 0.0
            })
            .map(|trade| trade.at_ns)
            .max();
        let latest_adverse_depth_ns = self
            .book_deltas
            .iter()
            .filter(|delta| {
                let side_direction = if delta.outcome == owned_side {
                    1_i64
                } else {
                    -1_i64
                };
                let direction = side_direction.saturating_mul(delta.quantity_delta.signum());
                event_is_fresh_after(
                    delta.at_ns,
                    self.last_exit_causal_cut_ns,
                    market.now_ns,
                    self.market_max_age_ns,
                ) && direction < 0
            })
            .map(|delta| delta.at_ns)
            .max();
        let latest_opposite_provider_ns = latest_structured_provider_lead_at_after(
            &opposite.provider_contributions,
            self.last_exit_causal_cut_ns,
            market.now_ns,
            self.external_max_age_ns,
        );
        let latest_adverse_reference_ns = (self.reference_received_ns
            > self.last_exit_causal_cut_ns
            && metrics.reference_impulse < 0.0)
            .then_some(self.reference_received_ns);
        let latest_exit_structure_ns = latest_adverse_path_ns
            .into_iter()
            .chain(latest_adverse_trade_ns)
            .chain(latest_adverse_depth_ns)
            .chain(latest_opposite_provider_ns)
            .chain(latest_adverse_reference_ns)
            .max()
            .unwrap_or(0);

        let liquidation_ladder_fingerprint = ladder_fingerprint(
            &market.kalshi_book.sell_levels(owned_side),
            Some(owned_quantity),
        );
        if should_exit {
            let phase = if opposite_reversal || failed_thesis || unprogressed_adverse_failure {
                LegPhase::Reversal
            } else {
                LegPhase::Exhaustion
            };
            if self.phase != phase {
                self.set_phase(Some(owned_side), phase);
            }
            let new_capacity =
                self.last_exit_ladder_fingerprint != Some(liquidation_ladder_fingerprint);
            let newer_exit_structure = latest_exit_structure_ns > self.last_exit_causal_cut_ns;
            if !self.exit_pending || new_capacity || newer_exit_structure {
                let latched_capacity_retry = self.exit_pending && new_capacity;
                self.exit_pending = true;
                self.last_exit_ladder_fingerprint = Some(liquidation_ladder_fingerprint);
                self.last_exit_causal_cut_ns =
                    self.last_causal_event_ns.max(latest_exit_structure_ns);
                let mut causes = transition_causes(&metrics, "strategy_transition:structural_exit");
                if supported_retreat {
                    causes.push("owned_path:scale_normalized_supported_retreat".to_owned());
                }
                if supported_liquidity_loss {
                    causes.push("owned_path:displayed_full_liquidation_capacity_lost".to_owned());
                }
                if opposite_reversal {
                    causes.push("owned_path:newer_opposite_reversal".to_owned());
                }
                if failed_thesis {
                    causes.push("owned_path:measured_failed_thesis".to_owned());
                }
                if unprogressed_adverse_failure {
                    causes.push("owned_path:measured_failed_thesis".to_owned());
                }
                if latched_capacity_retry {
                    causes.push(
                        "owned_path:latched_structural_exit_retry_on_new_capacity".to_owned(),
                    );
                }
                if exhausted {
                    causes.push("owned_path:exhaustion_after_progress".to_owned());
                }
                if recovered_structural_retreat {
                    causes.push(
                        "owned_path:durable_quantity_walked_highwater_retreat_at_current_book"
                            .to_owned(),
                    );
                }
                if recovered_failed_thesis {
                    causes.push("owned_path:durable_origin_retreat_at_current_book".to_owned());
                }
                if exhaustion_at_highwater {
                    causes.push(
                        "owned_path:post_highwater_advancement_stalled_with_independent_adverse_events"
                            .to_owned(),
                    );
                }
                if repeated_adverse_event_run {
                    causes.push("owned_path:post_highwater_repeated_adverse_event_run".to_owned());
                }
                if metrics.post_peak_kalshi_trade_flow < 0.0 {
                    causes.push("post_highwater:opposing_kalshi_trade_flow".to_owned());
                }
                if metrics.post_peak_depth_pressure < 0.0 {
                    causes.push("post_highwater:adverse_ordered_depth".to_owned());
                }
                if metrics.post_peak_path_move_micros < 0 {
                    causes.push("post_highwater:executable_path_retreat".to_owned());
                }
                if metrics.post_peak_external_evidence < 0.0 {
                    causes.push("post_highwater:adverse_provider_evidence".to_owned());
                }
                let urgency = ((retreat + opposite.evidence_micros.max(0.0))
                    / adaptive_floor.max(1.0))
                .clamp(0.0, 8.0);
                return self.transition(
                    LegAction::Exit,
                    Some(owned_side),
                    phase,
                    metrics,
                    causes,
                    urgency,
                );
            }
        }

        if self.exit_pending {
            let exit_cut = self.last_exit_causal_cut_ns;
            let newer_advance_after_exit =
                latest_directional_step_ns(&self.price_history, owned_side, true).is_some_and(
                    |at_ns| {
                        event_is_fresh_after(at_ns, exit_cut, market.now_ns, self.market_max_age_ns)
                    },
                );
            let exit_cut_trade_flow = kalshi_trade_flow_after(
                &self.kalshi_trades,
                owned_side,
                market.now_ns,
                self.market_max_age_ns,
                exit_cut,
            );
            let exit_cut_depth_pressure = book_delta_pressure_after(
                &self.book_deltas,
                owned_side,
                book.liquidation_bid_raw().unwrap_or_default(),
                metrics.noise_scale_micros,
                market.now_ns,
                self.market_max_age_ns,
                exit_cut,
            );
            let (exit_cut_external, exit_cut_external_count) = external_evidence_after(
                &self.venues,
                &self.external_trades,
                &self.external_books,
                owned_side,
                exit_cut,
                market.now_ns,
                self.external_max_age_ns,
            );
            let newer_support_after_exit = exit_cut_trade_flow > 0.0
                || exit_cut_depth_pressure > 0.0
                || (exit_cut_external_count > 0 && exit_cut_external > 0.0)
                || (self.reference_received_ns > exit_cut && metrics.reference_impulse > 0.0);
            let renewed_progress = (metrics.recent_advancing_steps >= 2
                || (metrics.recent_advancing_steps >= 1 && newer_support_after_exit))
                && newer_advance_after_exit
                && metrics.fast_bid_move_micros > 0
                && metrics.evidence_micros > 0.0
                && opposite.evidence_micros <= metrics.evidence_micros;
            if renewed_progress {
                self.exit_pending = false;
            } else if self.last_exit_ladder_fingerprint != Some(liquidation_ladder_fingerprint) {
                self.last_exit_ladder_fingerprint = Some(liquidation_ladder_fingerprint);
                self.last_exit_causal_cut_ns = self.last_causal_event_ns;
                return self.transition(
                    LegAction::Exit,
                    Some(owned_side),
                    self.phase,
                    metrics,
                    vec!["owned_path:latched_structural_exit_retry_on_new_capacity".to_owned()],
                    1.0,
                );
            } else {
                // Preserve the causal exit identity until it is either
                // submitted, explicitly released by the supervisor, filled,
                // or invalidated by genuinely newer renewed progress. A
                // duplicate evaluation of the same adverse event must not
                // mutate the phase/transition ID and make a legitimate
                // unsubmitted-owner retry impossible.
                return self.transition(
                    LegAction::Hold,
                    Some(owned_side),
                    self.phase,
                    metrics,
                    vec![
                        "owned_path:structural_exit_latched_awaiting_new_execution_truth"
                            .to_owned(),
                    ],
                    0.0,
                );
            }
        }

        let supported_progress = metrics.recent_advancing_steps >= 2
            || (metrics.recent_advancing_steps >= 1
                && metrics.fast_move_micros > 0
                && (metrics.fast_bid_move_micros > metrics.noise_scale_micros
                    || metrics.kalshi_trade_flow > 0.0
                    || metrics.kalshi_trade_impact > 0.0
                    || metrics.depth_pressure > 0.0
                    || metrics.replenishment_pressure > 0.0
                    || metrics.external_impulse > 0.0
                    || metrics.external_trade_flow > 0.0));
        let phase = if supported_progress && self.phase == LegPhase::Pullback {
            LegPhase::Resumption
        } else if supported_progress {
            LegPhase::Advancement
        } else if metrics.recent_retreat_steps >= 1 && metrics.fast_bid_move_micros < 0 {
            LegPhase::Pullback
        } else {
            self.phase
        };
        if self.phase != phase {
            self.set_phase(Some(owned_side), phase);
        }
        self.transition(
            LegAction::Hold,
            Some(owned_side),
            phase,
            metrics,
            vec!["owned_path:leg_intact".to_owned()],
            0.0,
        )
    }

    fn set_phase(&mut self, side: Option<Outcome>, phase: LegPhase) {
        self.prior_phase = self.phase;
        if self.active_side != side {
            self.leg_id = self.leg_id.saturating_add(1);
            self.peak_bid = None;
            self.peak_liquidation_notional_micros = None;
            self.peak_bid_at_ns = None;
        }
        if self.active_side != side || self.phase != phase {
            self.transition_id = self.transition_id.saturating_add(1);
            self.phase_causal_cut_ns = self.last_causal_event_ns;
        }
        self.active_side = side;
        self.phase = phase;
    }

    fn transition(
        &self,
        action: LegAction,
        side: Option<Outcome>,
        phase: LegPhase,
        metrics: LegMetrics,
        causes: Vec<String>,
        urgency: f64,
    ) -> LegTransition {
        let current = self.history.back().copied();
        LegTransition {
            asset: self.asset,
            contract_generation: self.contract_generation,
            causal_cut_ns: self
                .last_causal_event_ns
                .max(current.map_or(0, |point| point.at_ns)),
            book_version: current.map_or(0, |point| point.version),
            leg_id: self.leg_id,
            transition_id: self.transition_id,
            prior_phase: self.prior_phase,
            phase,
            action,
            side,
            entry_basis: self.active_entry_basis,
            urgency,
            book: side.and_then(|outcome| current.map(|point| point.side(outcome))),
            metrics,
            causes,
        }
    }

    fn side_metrics(
        &self,
        market: &CausalMarketState,
        outcome: Outcome,
        evidence: &AssetEvidence,
        price_tick: PriceMicros,
    ) -> LegMetrics {
        let current_point = self.history.back().copied().unwrap_or(BookPoint {
            at_ns: market.now_ns,
            version: 0,
            yes: SideBookState::default(),
            no: SideBookState::default(),
        });
        let current = current_point.side(outcome);
        let current_bid = current.liquidation_bid_raw().unwrap_or_default();
        let fast_path = path_change(&self.price_history, outcome, 2);
        let medium_path = path_change(&self.price_history, outcome, 8);
        let slow_path = path_change(&self.price_history, outcome, 32);
        let fast_move = fast_path.move_micros;
        let medium_move = medium_path.move_micros;
        let slow_move = slow_path.move_micros;
        let (recent_advancing_steps, recent_retreat_steps) = recent_directional_steps(
            &self.price_history,
            outcome,
            market.now_ns,
            self.market_max_age_ns,
        );
        let (acceleration, acceleration_per_second_squared) =
            path_acceleration(&self.price_history, outcome);
        let noise = robust_book_noise(&self.price_history, outcome)
            .max(price_tick.raw())
            .max(1);
        let spread = current.spread_raw().unwrap_or_default().max(0);
        let previous = self
            .history
            .get(self.history.len().saturating_sub(2))
            .map_or(current, |point| point.side(outcome));
        let spread_change = spread.saturating_sub(previous.spread_raw().unwrap_or(spread));
        let bid_depth_change = current
            .bid_depth
            .raw()
            .saturating_sub(previous.bid_depth.raw());
        let ask_depth_change = current
            .ask_depth
            .raw()
            .saturating_sub(previous.ask_depth.raw());
        let flow = kalshi_trade_flow(
            &self.kalshi_trades,
            outcome,
            market.now_ns,
            self.market_max_age_ns,
        );
        let (recent_kalshi_trade_count, supportive_kalshi_trade_count, opposing_kalshi_trade_count) =
            kalshi_trade_counts(
                &self.kalshi_trades,
                outcome,
                market.now_ns,
                self.market_max_age_ns,
            );
        let trade_impact = kalshi_trade_impact(
            &self.kalshi_trades,
            outcome,
            current_bid,
            market.now_ns,
            self.market_max_age_ns,
            noise.max(spread.saturating_div(2)).max(1),
        );
        let latest_kalshi_trade = self.kalshi_trades.back();
        let snapshot_depth_pressure = depth_pressure(&self.history, outcome);
        let ordered_depth_pressure = book_delta_pressure(
            &self.book_deltas,
            outcome,
            current_bid,
            noise,
            market.now_ns,
            self.market_max_age_ns,
        );
        let depth_pressure = (snapshot_depth_pressure + ordered_depth_pressure).clamp(-1.0, 1.0);
        let replenishment_pressure = replenishment_pressure(bid_depth_change, ask_depth_change);
        let (completed_prior_run_micros, completed_prior_run_steps) =
            completed_prior_directional_run(
                &self.price_history,
                outcome,
                market.now_ns,
                self.market_max_age_ns,
            );
        let direction = if outcome == Outcome::Yes { 1.0 } else { -1.0 };
        let structural_scale = noise.max(1) as f64;
        // The three path spans overlap. Convex weights prevent one isolated
        // tick from being counted three times while sustained movement still
        // advances naturally. Independent flow/depth/impact can confirm an
        // early move without imposing a timer or provider quorum.
        let local_micros = 0.5 * fast_move as f64
            + 0.3 * medium_move as f64
            + 0.2 * slow_move as f64
            + structural_scale
                * (0.65 * flow
                    + 0.45 * depth_pressure
                    + 0.35 * trade_impact
                    + 0.25 * replenishment_pressure);
        // Settlement is USD-denominated while part of the source mesh is
        // USDT-quoted. Apply the observed USD/USDT return only in proportion
        // to those represented provider families. This is a causal unit
        // conversion, not an independent directional vote or entry gate.
        let quote_basis_context = evidence.basis * evidence.basis_family_share;
        let asset_context = match self.asset {
            Asset::Btc => {
                evidence.impulse
                    + 0.7 * evidence.trade_flow
                    + 0.35 * evidence.book_pressure
                    + 0.35 * evidence.reference
                    + quote_basis_context
            }
            Asset::Doge => {
                evidence.impulse
                    + 0.65 * evidence.trade_flow
                    + 0.4 * evidence.book_pressure
                    + 0.45 * evidence.reference
                    + quote_basis_context
            }
            Asset::Sol => {
                evidence.impulse
                    + evidence.trade_flow
                    + 0.35 * evidence.book_pressure
                    + 0.35 * evidence.reference
                    + quote_basis_context
                    + 0.5 * evidence.specialist
            }
        };
        let contextual_micros = structural_scale * direction * asset_context;
        let opposing = (-local_micros - contextual_micros).max(0.0);
        let mut provider_contributions = evidence.providers.clone();
        for provider in &mut provider_contributions {
            provider.normalized_impulse *= direction;
            provider.directional_return_run = if direction > 0.0 {
                provider.directional_return_run
            } else {
                provider.directional_return_run.saturating_neg()
            };
            provider.genuine_trade_flow *= direction;
            provider.book_move_impulse *= direction;
            provider.book_quantity_change_pressure *= direction;
            provider.book_pressure *= direction;
            provider.kalshi_response_micros =
                (direction as i64).saturating_mul(provider.kalshi_response_micros);
        }
        let mut provider_leaders = provider_contributions
            .iter()
            .filter(|provider| {
                provider_contributes_to_structured_family(provider, &provider_contributions, 0)
            })
            .map(|provider| {
                format!(
                    "{}:{}:impulse={:.4}:flow={:.4}:book={:.4}:{}ms",
                    provider.provider,
                    provider.source_id,
                    provider.normalized_impulse,
                    provider.genuine_trade_flow,
                    provider.book_move_impulse + provider.book_pressure,
                    provider.age_ms,
                )
            })
            .collect::<Vec<_>>();
        provider_leaders.sort();
        provider_leaders.truncate(8);
        let mut specialist_contributions = evidence.specialists.clone();
        for specialist in &mut specialist_contributions {
            specialist.signed_contribution *= direction;
        }
        let mut recent_ordered_event_ids = self
            .kalshi_trades
            .iter()
            .rev()
            .take(8)
            .map(|event| (event.at_ns, event.identity.clone()))
            .chain(
                self.external_trades
                    .values()
                    .filter_map(|trades| trades.back())
                    .map(|event| (event.at_ns, event.identity.clone())),
            )
            .chain(
                self.external_books
                    .values()
                    .filter_map(|books| books.back())
                    .map(|event| (event.at_ns, event.identity.clone())),
            )
            .chain(
                self.book_deltas
                    .iter()
                    .rev()
                    .take(8)
                    .map(|event| (event.at_ns, event.identity.clone())),
            )
            .filter(|(at_ns, _)| market.now_ns.saturating_sub(*at_ns) <= self.market_max_age_ns)
            .collect::<Vec<_>>();
        recent_ordered_event_ids.sort_by_key(|(at_ns, _)| std::cmp::Reverse(*at_ns));
        recent_ordered_event_ids.truncate(8);
        let recent_ordered_event_ids = recent_ordered_event_ids
            .into_iter()
            .map(|(_, identity)| identity)
            .collect();
        let reference_distance_bps =
            market
                .reference_value
                .zip(market.strike)
                .and_then(|(reference, strike)| {
                    (reference.is_finite() && strike.is_finite() && strike > 0.0)
                        .then_some((reference - strike) / strike * 10_000.0)
                });
        let reference_window_distance_bps = market
            .reference_window_average
            .zip(market.strike)
            .and_then(|(average, strike)| {
                (average.is_finite() && strike.is_finite() && strike > 0.0)
                    .then_some((average - strike) / strike * 10_000.0)
            });
        LegMetrics {
            fast_move_micros: fast_move,
            medium_move_micros: medium_move,
            slow_move_micros: slow_move,
            fast_bid_move_micros: fast_path.bid_move_micros,
            medium_bid_move_micros: medium_path.bid_move_micros,
            slow_bid_move_micros: slow_path.bid_move_micros,
            fast_ask_move_micros: fast_path.ask_move_micros,
            medium_ask_move_micros: medium_path.ask_move_micros,
            slow_ask_move_micros: slow_path.ask_move_micros,
            recent_advancing_steps,
            recent_retreat_steps,
            acceleration_micros: acceleration,
            fast_elapsed_ms: fast_path.elapsed_ns / 1_000_000,
            medium_elapsed_ms: medium_path.elapsed_ns / 1_000_000,
            slow_elapsed_ms: slow_path.elapsed_ns / 1_000_000,
            fast_velocity_micros_per_second: velocity_per_second(fast_path),
            medium_velocity_micros_per_second: velocity_per_second(medium_path),
            slow_velocity_micros_per_second: velocity_per_second(slow_path),
            acceleration_micros_per_second_squared: acceleration_per_second_squared,
            noise_scale_micros: noise,
            spread_micros: spread,
            spread_change_micros: spread_change,
            bid_depth_change_centis: bid_depth_change,
            ask_depth_change_centis: ask_depth_change,
            kalshi_trade_flow: flow,
            kalshi_trade_impact: trade_impact,
            recent_kalshi_trade_count,
            supportive_kalshi_trade_count,
            opposing_kalshi_trade_count,
            latest_kalshi_trade_id: latest_kalshi_trade.map(|trade| trade.identity.clone()),
            latest_kalshi_trade_received_at_ns: latest_kalshi_trade.map(|trade| trade.at_ns),
            latest_kalshi_trade_outcome: latest_kalshi_trade.map(|trade| trade.outcome),
            latest_kalshi_trade_aggressor: latest_kalshi_trade.map(|trade| trade.aggressor),
            latest_kalshi_trade_price: latest_kalshi_trade.map(|trade| trade.price),
            latest_kalshi_trade_quantity: latest_kalshi_trade.map(|trade| trade.quantity),
            depth_pressure,
            replenishment_pressure,
            post_peak_kalshi_trade_flow: 0.0,
            post_peak_depth_pressure: 0.0,
            post_peak_path_move_micros: 0,
            post_peak_external_evidence: 0.0,
            post_peak_adverse_channels: 0,
            post_peak_event_count: 0,
            post_peak_trade_event_count: 0,
            post_peak_depth_event_count: 0,
            post_peak_price_event_count: 0,
            post_peak_external_event_count: 0,
            post_peak_adverse_trade_event_count: 0,
            post_peak_adverse_depth_event_count: 0,
            post_peak_adverse_external_event_count: 0,
            post_peak_adverse_provider_family_count: 0,
            peak_bid_at_ns: None,
            current_liquidation_limit: None,
            current_liquidation_average_price: None,
            current_liquidation_notional_micros: None,
            peak_liquidation_limit: None,
            peak_liquidation_average_price: None,
            peak_liquidation_notional_micros: None,
            external_impulse: direction * evidence.impulse,
            external_trade_flow: direction * evidence.trade_flow,
            external_book_pressure: direction * evidence.book_pressure,
            provider_flow_persistence: direction * evidence.flow_persistence,
            provider_flow_flip: direction * evidence.flow_flip,
            provider_flow_transition_at_ns: evidence.flow_transition_at_ns,
            completed_prior_run_micros,
            completed_prior_run_steps,
            reference_impulse: direction * evidence.reference,
            basis_impulse: direction * quote_basis_context,
            basis_family_share: evidence.basis_family_share,
            specialist_impulse: direction * evidence.specialist,
            reference_value: market.reference_value,
            strike: market.strike,
            reference_distance_bps,
            reference_window_average: market.reference_window_average,
            reference_window_distance_bps,
            settlement_window_count: market.reference_window_count,
            time_to_close_ms: market.close_time_ms.map(|close| {
                close.saturating_sub(i64::try_from(market.now_ns / 1_000_000).unwrap_or(i64::MAX))
            }),
            evidence_micros: local_micros + contextual_micros,
            opposing_evidence_micros: opposing,
            provider_breadth: evidence.breadth,
            provider_dispersion: evidence.dispersion,
            provider_leaders,
            provider_contributions,
            specialist_contributions,
            recent_ordered_event_ids,
            degraded_sources: degraded_sources(
                market,
                self.market_max_age_ns,
                self.external_max_age_ns,
                self.reference_max_age_ns,
            ),
            explicitly_non_authoritative_sources: explicitly_non_authoritative_sources(market),
        }
    }

    fn asset_evidence(
        &self,
        market: &CausalMarketState,
        current_yes_bid_raw: Option<i64>,
        kalshi_scale_micros: i64,
    ) -> AssetEvidence {
        let mut evidence = external_evidence(
            &self.venues,
            &self.external_trades,
            &self.external_books,
            market.now_ns,
            self.external_max_age_ns,
            current_yes_bid_raw,
            kalshi_scale_micros,
        );
        let flow_phase = external_flow_phase(
            &self.external_trades,
            market.now_ns,
            self.external_max_age_ns,
        );
        evidence.flow_persistence = flow_phase.persistence;
        evidence.flow_flip = flow_phase.flip;
        evidence.flow_transition_at_ns = flow_phase.transition_at_ns;
        evidence.reference = if market.now_ns.saturating_sub(self.reference_received_ns)
            <= self.reference_max_age_ns
        {
            normalized_log_impulse(
                self.reference_level,
                self.prior_reference_level,
                evidence.return_scale,
            ) / (1.0
                + market.now_ns.saturating_sub(self.reference_received_ns) as f64 / 1_000_000_000.0)
        } else {
            0.0
        };
        evidence.basis =
            if market.now_ns.saturating_sub(self.basis_received_ns) <= self.reference_max_age_ns {
                normalized_log_impulse(
                    self.basis_level,
                    self.prior_basis_level,
                    evidence.return_scale,
                ) / (1.0
                    + market.now_ns.saturating_sub(self.basis_received_ns) as f64 / 1_000_000_000.0)
            } else {
                0.0
            };
        let (specialist, specialists) = specialist_evidence(market, self.external_max_age_ns);
        evidence.basis_family_share = usdt_provider_family_share(&evidence.providers);
        evidence.specialist = specialist;
        evidence.specialists = specialists;
        evidence
    }
}

fn side_book(book: &bot_domain::ExecutableBook, outcome: Outcome) -> SideBookState {
    let bid = book.best_wire_bid(outcome);
    let ask = book.best_wire_ask(outcome);
    let bid_depth = book
        .sell_levels(outcome)
        .iter()
        .fold(0_i64, |total, level| {
            total.saturating_add(level.quantity.raw())
        });
    let ask_depth = book.buy_levels(outcome).iter().fold(0_i64, |total, level| {
        total.saturating_add(level.quantity.raw())
    });
    SideBookState {
        bid: bid.map(|level| level.price),
        ask: ask.map(|level| level.price),
        bid_quantity: bid.map_or(QuantityCenticontracts::ZERO, |level| level.quantity),
        ask_quantity: ask.map_or(QuantityCenticontracts::ZERO, |level| level.quantity),
        bid_depth: QuantityCenticontracts::from_raw(bid_depth),
        ask_depth: QuantityCenticontracts::from_raw(ask_depth),
    }
}

fn ladder_fingerprint(
    levels: &[bot_domain::market::BookLevel],
    requested_quantity: Option<QuantityCenticontracts>,
) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    let mut mix = |value: i64| {
        for byte in value.to_be_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    };
    let mut remaining = requested_quantity.map(QuantityCenticontracts::raw);
    mix(remaining.unwrap_or(-1));
    for level in levels {
        if remaining.is_some_and(|quantity| quantity <= 0) {
            break;
        }
        let available = level.quantity.raw().max(0);
        let admitted = remaining.map_or(available, |quantity| available.min(quantity));
        if admitted <= 0 {
            continue;
        }
        mix(level.price.raw());
        mix(admitted);
        if let Some(quantity) = &mut remaining {
            *quantity = quantity.saturating_sub(admitted);
        }
    }
    mix(remaining.unwrap_or(0));
    hash
}

#[derive(Debug, Clone, Copy, Default)]
struct PathChange {
    move_micros: i64,
    bid_move_micros: i64,
    ask_move_micros: i64,
    elapsed_ns: u64,
}

#[derive(Debug, Clone, Copy)]
struct LiquidationWalk {
    limit: PriceMicros,
    average_price: PriceMicros,
    notional_micros: i64,
}

fn path_change(history: &VecDeque<BookPoint>, outcome: Outcome, events_back: usize) -> PathChange {
    let Some(current) = history.back().copied() else {
        return PathChange::default();
    };
    let baseline_index = history.len().saturating_sub(events_back.saturating_add(1));
    let baseline = history.get(baseline_index).copied().unwrap_or(current);
    let current_side = current.side(outcome);
    let baseline_side = baseline.side(outcome);
    let bid_move_micros = current_side
        .bid
        .zip(baseline_side.bid)
        .map_or(0, |(current, baseline)| {
            current.raw().saturating_sub(baseline.raw())
        });
    let ask_move_micros = current_side
        .ask
        .zip(baseline_side.ask)
        .map_or(0, |(current, baseline)| {
            current.raw().saturating_sub(baseline.raw())
        });
    PathChange {
        move_micros: coherent_directional_move(bid_move_micros, ask_move_micros),
        bid_move_micros,
        ask_move_micros,
        elapsed_ns: current.at_ns.saturating_sub(baseline.at_ns),
    }
}

fn coherent_directional_move(bid_move_micros: i64, ask_move_micros: i64) -> i64 {
    match (bid_move_micros.signum(), ask_move_micros.signum()) {
        (0, _) => ask_move_micros,
        (_, 0) => bid_move_micros,
        (bid_direction, ask_direction) if bid_direction == ask_direction => bid_direction
            .saturating_mul(
                bid_move_micros
                    .unsigned_abs()
                    .min(ask_move_micros.unsigned_abs()) as i64,
            ),
        _ => 0,
    }
}

fn velocity_per_second(change: PathChange) -> f64 {
    if change.elapsed_ns == 0 {
        return 0.0;
    }
    change.move_micros as f64 * 1_000_000_000.0 / change.elapsed_ns as f64
}

fn path_acceleration(history: &VecDeque<BookPoint>, outcome: Outcome) -> (i64, f64) {
    if history.len() < 3 {
        return (0, 0.0);
    }
    let prior = history[history.len() - 3];
    let previous = history[history.len() - 2];
    let current = history[history.len() - 1];
    let previous_change = consecutive_executable_move(prior.side(outcome), previous.side(outcome));
    let current_change = consecutive_executable_move(previous.side(outcome), current.side(outcome));
    let previous_velocity = velocity_per_second(PathChange {
        move_micros: previous_change,
        bid_move_micros: 0,
        ask_move_micros: 0,
        elapsed_ns: previous.at_ns.saturating_sub(prior.at_ns),
    });
    let current_velocity = velocity_per_second(PathChange {
        move_micros: current_change,
        bid_move_micros: 0,
        ask_move_micros: 0,
        elapsed_ns: current.at_ns.saturating_sub(previous.at_ns),
    });
    let acceleration_elapsed_ns = current.at_ns.saturating_sub(prior.at_ns) / 2;
    let acceleration = if acceleration_elapsed_ns == 0 {
        0.0
    } else {
        (current_velocity - previous_velocity) * 1_000_000_000.0 / acceleration_elapsed_ns as f64
    };
    (current_change.saturating_sub(previous_change), acceleration)
}

fn consecutive_executable_move(previous: SideBookState, current: SideBookState) -> i64 {
    let bid_move = current
        .bid
        .zip(previous.bid)
        .map_or(0, |(current, previous)| {
            current.raw().saturating_sub(previous.raw())
        });
    let ask_move = current
        .ask
        .zip(previous.ask)
        .map_or(0, |(current, previous)| {
            current.raw().saturating_sub(previous.raw())
        });
    coherent_directional_move(bid_move, ask_move)
}

fn recent_directional_steps(
    history: &VecDeque<BookPoint>,
    outcome: Outcome,
    now_ns: u64,
    max_age_ns: u64,
) -> (u8, u8) {
    let mut advancing = 0_u8;
    let mut retreating = 0_u8;
    let mut trailing_direction = 0_i64;
    let recent = history.iter().rev().take(7).copied().collect::<Vec<_>>();
    for pair in recent.windows(2) {
        if pair[0].at_ns > now_ns || now_ns.saturating_sub(pair[0].at_ns) > max_age_ns {
            break;
        }
        let change = consecutive_executable_move(pair[1].side(outcome), pair[0].side(outcome));
        let direction = change.signum();
        if direction == 0 {
            break;
        }
        if trailing_direction == 0 {
            trailing_direction = direction;
        } else if direction != trailing_direction {
            break;
        }
        if direction > 0 {
            advancing = advancing.saturating_add(1);
        } else {
            retreating = retreating.saturating_add(1);
        }
    }
    (advancing, retreating)
}

fn completed_prior_directional_run(
    history: &VecDeque<BookPoint>,
    outcome: Outcome,
    now_ns: u64,
    max_age_ns: u64,
) -> (i64, u8) {
    let changes = history
        .iter()
        .zip(history.iter().skip(1))
        .filter_map(|(previous, current)| {
            (previous.at_ns <= now_ns
                && current.at_ns <= now_ns
                && now_ns.saturating_sub(previous.at_ns) <= max_age_ns
                && now_ns.saturating_sub(current.at_ns) <= max_age_ns)
                .then_some(consecutive_executable_move(
                    previous.side(outcome),
                    current.side(outcome),
                ))
        })
        .filter(|change| *change != 0)
        .collect::<Vec<_>>();
    let Some(current_direction) = changes.last().map(|change| change.signum()) else {
        return (0, 0);
    };
    let mut reached_prior_run = false;
    let mut prior_move = 0_i64;
    let mut prior_steps = 0_u8;
    for change in changes.into_iter().rev() {
        if !reached_prior_run {
            if change.signum() == current_direction {
                continue;
            }
            reached_prior_run = true;
        }
        if change.signum() != -current_direction {
            break;
        }
        prior_move = prior_move.saturating_add(change);
        prior_steps = prior_steps.saturating_add(1);
    }
    (prior_move, prior_steps)
}

fn latest_directional_step_ns(
    history: &VecDeque<BookPoint>,
    outcome: Outcome,
    advancing: bool,
) -> Option<u64> {
    history
        .iter()
        .zip(history.iter().skip(1))
        .rev()
        .find_map(|(previous, current)| {
            let change = consecutive_executable_move(previous.side(outcome), current.side(outcome));
            ((advancing && change > 0) || (!advancing && change < 0)).then_some(current.at_ns)
        })
}

fn event_is_fresh_after(at_ns: u64, cut_ns: u64, now_ns: u64, max_age_ns: u64) -> bool {
    at_ns > cut_ns && at_ns <= now_ns && now_ns.saturating_sub(at_ns) <= max_age_ns
}

fn path_change_after(history: &VecDeque<BookPoint>, outcome: Outcome, after_ns: u64) -> PathChange {
    let Some(current) = history.back().copied() else {
        return PathChange::default();
    };
    if current.at_ns <= after_ns {
        return PathChange::default();
    }
    let baseline = history
        .iter()
        .rev()
        .find(|point| point.at_ns <= after_ns)
        .copied()
        .or_else(|| history.front().copied())
        .unwrap_or(current);
    let current_side = current.side(outcome);
    let baseline_side = baseline.side(outcome);
    let bid_move_micros = current_side
        .bid
        .zip(baseline_side.bid)
        .map_or(0, |(current, baseline)| {
            current.raw().saturating_sub(baseline.raw())
        });
    let ask_move_micros = current_side
        .ask
        .zip(baseline_side.ask)
        .map_or(0, |(current, baseline)| {
            current.raw().saturating_sub(baseline.raw())
        });
    PathChange {
        move_micros: coherent_directional_move(bid_move_micros, ask_move_micros),
        bid_move_micros,
        ask_move_micros,
        elapsed_ns: current.at_ns.saturating_sub(baseline.at_ns),
    }
}

fn structural_scale(
    history: &VecDeque<BookPoint>,
    outcome: Outcome,
    price_tick: PriceMicros,
) -> i64 {
    robust_book_noise(history, outcome)
        .max(price_tick.raw())
        .max(1)
}

fn scale_positive_raw(value: i64, numerator: i64, denominator: i64) -> i64 {
    if value <= 0 || numerator <= 0 || denominator <= 0 {
        return 0;
    }
    let scaled = i128::from(value).saturating_mul(i128::from(numerator)) / i128::from(denominator);
    i64::try_from(scaled).unwrap_or(i64::MAX)
}

fn quantity_walked_liquidation(
    book: &bot_domain::ExecutableBook,
    outcome: Outcome,
    quantity: QuantityCenticontracts,
) -> Option<LiquidationWalk> {
    let mut remaining = quantity.raw();
    let mut limit = None;
    let mut weighted_price_centis = 0_i128;
    for level in book.sell_levels(outcome) {
        if remaining <= 0 {
            break;
        }
        let take = remaining.min(level.quantity.raw().max(0));
        if take == 0 {
            continue;
        }
        remaining = remaining.saturating_sub(take);
        limit = Some(level.price);
        weighted_price_centis = weighted_price_centis
            .saturating_add(i128::from(level.price.raw()).saturating_mul(i128::from(take)));
    }
    if remaining != 0 || quantity.raw() <= 0 {
        return None;
    }
    let limit = limit?;
    let average_raw = i64::try_from(weighted_price_centis / i128::from(quantity.raw())).ok()?;
    let notional_micros = i64::try_from(weighted_price_centis / 100).ok()?;
    Some(LiquidationWalk {
        limit,
        average_price: PriceMicros::from_raw(average_raw),
        notional_micros,
    })
}

fn robust_book_noise(history: &VecDeque<BookPoint>, outcome: Outcome) -> i64 {
    let mut points = history.iter().rev().take(65).copied().collect::<Vec<_>>();
    points.reverse();
    let mut signed_changes = points
        .windows(2)
        .map(|pair| consecutive_executable_move(pair[0].side(outcome), pair[1].side(outcome)))
        .filter(|change| *change != 0)
        .collect::<Vec<_>>();
    if signed_changes.is_empty() {
        return 1;
    }
    let median_move = median_i64(&mut signed_changes).unwrap_or_default();
    let mut deviations = signed_changes
        .into_iter()
        .map(|change| change.saturating_sub(median_move).abs())
        .collect::<Vec<_>>();
    median_i64(&mut deviations).unwrap_or(1).max(1)
}

fn depth_pressure(history: &VecDeque<BookPoint>, outcome: Outcome) -> f64 {
    let Some(current) = history.back().map(|point| point.side(outcome)) else {
        return 0.0;
    };
    let Some(previous) = history
        .get(history.len().saturating_sub(2))
        .map(|point| point.side(outcome))
    else {
        return 0.0;
    };
    let bid_change = current
        .bid_depth
        .raw()
        .saturating_sub(previous.bid_depth.raw()) as f64;
    let ask_change = current
        .ask_depth
        .raw()
        .saturating_sub(previous.ask_depth.raw()) as f64;
    let scale = (current.bid_depth.raw().abs()
        + current.ask_depth.raw().abs()
        + previous.bid_depth.raw().abs()
        + previous.ask_depth.raw().abs())
    .max(1) as f64;
    ((bid_change - ask_change) / scale).clamp(-1.0, 1.0)
}

fn replenishment_pressure(bid_depth_change: i64, ask_depth_change: i64) -> f64 {
    let total = bid_depth_change
        .unsigned_abs()
        .saturating_add(ask_depth_change.unsigned_abs()) as f64;
    if total == 0.0 {
        0.0
    } else {
        (bid_depth_change as f64 - ask_depth_change as f64) / total
    }
}

fn book_delta_pressure(
    deltas: &VecDeque<BookDeltaPoint>,
    outcome: Outcome,
    current_bid_raw: i64,
    noise_raw: i64,
    now_ns: u64,
    max_age_ns: u64,
) -> f64 {
    book_delta_pressure_after(
        deltas,
        outcome,
        current_bid_raw,
        noise_raw,
        now_ns,
        max_age_ns,
        0,
    )
}

fn book_delta_pressure_after(
    deltas: &VecDeque<BookDeltaPoint>,
    outcome: Outcome,
    current_bid_raw: i64,
    noise_raw: i64,
    now_ns: u64,
    max_age_ns: u64,
    after_ns: u64,
) -> f64 {
    let mut signed = 0.0;
    let mut total = 0.0;
    let mut latest_direction = 0.0_f64;
    for (index, delta) in deltas.iter().rev().take(128).enumerate() {
        if delta.at_ns <= after_ns {
            continue;
        }
        let age_ns = now_ns.saturating_sub(delta.at_ns);
        if age_ns > max_age_ns {
            continue;
        }
        let age = age_ns as f64 / 1_000_000_000.0;
        let price_on_outcome = if delta.outcome == outcome {
            delta.price
        } else {
            delta.price.complement().unwrap_or(delta.price)
        };
        let distance = price_on_outcome.raw().abs_diff(current_bid_raw) as f64;
        let relevance = 1.0 / (1.0 + distance / noise_raw.max(1) as f64);
        let recency = 1.0 / ((1.0 + index as f64) * (1.0 + age));
        let magnitude = delta.quantity_delta.unsigned_abs() as f64 * relevance * recency;
        let side = if delta.outcome == outcome { 1.0 } else { -1.0 };
        let direction = side * delta.quantity_delta.signum() as f64;
        if direction == 0.0 {
            continue;
        }
        if latest_direction == 0.0 {
            latest_direction = direction;
        } else if direction != latest_direction {
            break;
        }
        signed += direction * magnitude;
        total += magnitude;
    }
    if total > 0.0 {
        (signed / total).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn kalshi_trade_flow(
    trades: &VecDeque<TradePoint>,
    outcome: Outcome,
    now_ns: u64,
    max_age_ns: u64,
) -> f64 {
    kalshi_trade_flow_after(trades, outcome, now_ns, max_age_ns, 0)
}

fn kalshi_trade_counts(
    trades: &VecDeque<TradePoint>,
    outcome: Outcome,
    now_ns: u64,
    max_age_ns: u64,
) -> (usize, usize, usize) {
    trades
        .iter()
        .filter(|trade| now_ns.saturating_sub(trade.at_ns) <= max_age_ns)
        .fold(
            (0_usize, 0_usize, 0_usize),
            |(all, supportive, opposing), trade| {
                let direction = kalshi_trade_direction(trade, outcome);
                (
                    all.saturating_add(usize::from(direction != 0.0)),
                    supportive.saturating_add(usize::from(direction > 0.0)),
                    opposing.saturating_add(usize::from(direction < 0.0)),
                )
            },
        )
}

fn kalshi_trade_flow_after(
    trades: &VecDeque<TradePoint>,
    outcome: Outcome,
    now_ns: u64,
    max_age_ns: u64,
    after_ns: u64,
) -> f64 {
    let mut signed = 0.0;
    let mut total = 0.0;
    let mut latest_direction = 0.0_f64;
    for (index, trade) in trades.iter().rev().take(64).enumerate() {
        if trade.at_ns <= after_ns {
            continue;
        }
        let age_ns = now_ns.saturating_sub(trade.at_ns);
        if age_ns > max_age_ns {
            continue;
        }
        let age = age_ns as f64 / 1_000_000_000.0;
        let recency = 1.0 / ((1.0 + index as f64) * (1.0 + age));
        let direction = kalshi_trade_direction(trade, outcome);
        if direction == 0.0 {
            continue;
        }
        if latest_direction == 0.0 {
            latest_direction = direction;
        } else if direction != latest_direction {
            break;
        }
        let quantity = trade.quantity.max(0.0) * recency;
        total += quantity;
        signed += direction * quantity;
    }
    if total > 0.0 {
        (signed / total).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn kalshi_trade_direction(trade: &TradePoint, outcome: Outcome) -> f64 {
    match (trade.aggressor, trade.outcome == outcome) {
        (TradeAggressor::Buy, true) | (TradeAggressor::Sell, false) => 1.0,
        (TradeAggressor::Buy, false) | (TradeAggressor::Sell, true) => -1.0,
        (TradeAggressor::Unknown, _) => 0.0,
    }
}

fn kalshi_trade_impact(
    trades: &VecDeque<TradePoint>,
    outcome: Outcome,
    current_bid_raw: i64,
    now_ns: u64,
    max_age_ns: u64,
    structural_scale_micros: i64,
) -> f64 {
    let mut response = 0.0;
    let mut weight = 0.0;
    for (index, trade) in trades.iter().rev().take(64).enumerate() {
        if kalshi_trade_direction(trade, outcome) == 0.0 {
            continue;
        }
        let age_ns = now_ns.saturating_sub(trade.at_ns);
        if age_ns > max_age_ns {
            continue;
        }
        let Some(anchor_bid_raw) = trade.bid_raw_at_event(outcome) else {
            continue;
        };
        let recency = 1.0 / ((1.0 + index as f64) * (1.0 + age_ns as f64 / 1_000_000_000.0));
        let quantity_weight = trade.quantity.max(0.0) * recency;
        response += current_bid_raw.saturating_sub(anchor_bid_raw) as f64
            / structural_scale_micros.max(1) as f64
            * quantity_weight;
        weight += quantity_weight;
    }
    if weight > 0.0 {
        (response / weight).clamp(-4.0, 4.0)
    } else {
        0.0
    }
}

fn external_book_pressure(
    events: &VecDeque<ExternalBookPoint>,
    now_ns: u64,
    max_age_ns: u64,
    after_ns: u64,
) -> (f64, usize, u64) {
    let mut signed = 0.0;
    let mut total = 0.0;
    let mut count = 0_usize;
    let mut last_at_ns = 0_u64;
    let mut latest_direction = 0.0_f64;
    for (index, event) in events.iter().rev().enumerate() {
        if event.at_ns <= after_ns || now_ns.saturating_sub(event.at_ns) > max_age_ns {
            continue;
        }
        let Some(pressure) = event.pressure.filter(|value| *value != 0.0) else {
            continue;
        };
        if latest_direction == 0.0 {
            latest_direction = pressure.signum();
        } else if pressure.signum() != latest_direction {
            break;
        }
        let age = now_ns.saturating_sub(event.at_ns) as f64 / 1_000_000_000.0;
        let weighted = pressure / ((1.0 + index as f64) * (1.0 + age));
        signed += weighted;
        total += weighted.abs();
        count = count.saturating_add(1);
        last_at_ns = last_at_ns.max(event.at_ns);
    }
    let pressure = if total > 0.0 {
        (signed / total).clamp(-1.0, 1.0)
    } else {
        0.0
    };
    (pressure, count, last_at_ns)
}

fn external_book_move(
    events: &VecDeque<ExternalBookPoint>,
    now_ns: u64,
    max_age_ns: u64,
    after_ns: u64,
    return_scale: f64,
) -> (f64, usize, u64) {
    let mut value = 0.0;
    let mut count = 0_usize;
    let mut last_at_ns = 0_u64;
    let mut latest_direction = 0.0_f64;
    for (index, event) in events.iter().rev().enumerate() {
        if event.at_ns <= after_ns
            || now_ns.saturating_sub(event.at_ns) > max_age_ns
            || event.coherent_price_return == 0.0
        {
            continue;
        }
        if latest_direction == 0.0 {
            latest_direction = event.coherent_price_return.signum();
        } else if event.coherent_price_return.signum() != latest_direction {
            break;
        }
        let age = now_ns.saturating_sub(event.at_ns) as f64 / 1_000_000_000.0;
        let scale = return_scale
            .max(event.coherent_price_return.abs())
            .max(f64::MIN_POSITIVE);
        value += event.coherent_price_return / scale / ((1.0 + index as f64) * (1.0 + age));
        count = count.saturating_add(1);
        last_at_ns = last_at_ns.max(event.at_ns);
    }
    (value.clamp(-4.0, 4.0), count, last_at_ns)
}

fn trailing_external_flow(
    points: &VecDeque<ExternalTradePoint>,
    after_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> (f64, f64, usize) {
    let mut signed = 0.0;
    let mut total = 0.0;
    let mut count = 0_usize;
    let mut latest_direction = 0.0_f64;
    for (index, trade) in points.iter().rev().enumerate() {
        if trade.at_ns <= after_ns || now_ns.saturating_sub(trade.at_ns) > max_age_ns {
            continue;
        }
        if trade.signed_quantity == 0.0 {
            continue;
        }
        if latest_direction == 0.0 {
            latest_direction = trade.signed_quantity.signum();
        } else if trade.signed_quantity.signum() != latest_direction {
            break;
        }
        let age = now_ns.saturating_sub(trade.at_ns) as f64 / 1_000_000_000.0;
        let weighted = trade.signed_quantity / ((1.0 + index as f64) * (1.0 + age));
        signed += weighted;
        total += weighted.abs();
        count = count.saturating_add(1);
    }
    (signed, total, count)
}

#[derive(Debug, Clone, Copy, Default)]
struct FlowPhaseEvidence {
    persistence: f64,
    flip: f64,
    transition_at_ns: Option<u64>,
}

fn external_flow_phase(
    trades: &BTreeMap<String, VecDeque<ExternalTradePoint>>,
    now_ns: u64,
    max_age_ns: u64,
) -> FlowPhaseEvidence {
    let mut by_family = BTreeMap::<String, Vec<FlowPhaseEvidence>>::new();
    for (source_id, points) in trades {
        let recent = points
            .iter()
            .rev()
            .filter(|trade| {
                trade.signed_quantity != 0.0
                    && trade.at_ns <= now_ns
                    && now_ns.saturating_sub(trade.at_ns) <= max_age_ns
            })
            .collect::<Vec<_>>();
        let Some(latest) = recent.first() else {
            continue;
        };
        let direction = latest.signed_quantity.signum();
        let latest_at_ns = latest.at_ns;
        let mut current_weight = 0.0;
        let mut current_count = 0_usize;
        let mut prior_weight = 0.0;
        let mut in_prior_run = false;
        for (index, trade) in recent.into_iter().enumerate() {
            let trade_direction = trade.signed_quantity.signum();
            let age = now_ns.saturating_sub(trade.at_ns) as f64 / 1_000_000_000.0;
            let weight = trade.signed_quantity.abs() / ((1.0 + index as f64) * (1.0 + age));
            if !in_prior_run && trade_direction == direction {
                current_weight += weight;
                current_count = current_count.saturating_add(1);
                continue;
            }
            if !in_prior_run && trade_direction == -direction {
                in_prior_run = true;
            }
            if in_prior_run && trade_direction == -direction {
                prior_weight += weight;
            } else if in_prior_run {
                break;
            }
        }
        let latest_age = now_ns.saturating_sub(latest_at_ns) as f64 / 1_000_000_000.0;
        let persistence = direction * current_count as f64
            / (current_count.saturating_add(1)) as f64
            / (1.0 + latest_age);
        let flip = if prior_weight > 0.0 && current_weight > 0.0 {
            direction * current_weight / (current_weight + prior_weight)
        } else {
            0.0
        };
        by_family
            .entry(provider_family(source_id))
            .or_default()
            .push(FlowPhaseEvidence {
                persistence,
                flip,
                transition_at_ns: (flip != 0.0).then_some(latest_at_ns),
            });
    }
    let mut family_persistence = Vec::new();
    let mut family_flips = Vec::new();
    let mut transitions = Vec::<(u64, f64)>::new();
    for evidence in by_family.into_values() {
        let mut persistence = evidence
            .iter()
            .map(|item| item.persistence)
            .collect::<Vec<_>>();
        let mut flips = evidence.iter().map(|item| item.flip).collect::<Vec<_>>();
        family_persistence.push(median_f64(&mut persistence).unwrap_or_default());
        let family_flip = median_f64(&mut flips).unwrap_or_default();
        family_flips.push(family_flip);
        transitions.extend(
            evidence
                .into_iter()
                .filter(|item| item.flip != 0.0 && item.flip.signum() == family_flip.signum())
                .filter_map(|item| item.transition_at_ns.map(|at_ns| (at_ns, family_flip))),
        );
    }
    let blend = |values: &mut Vec<f64>| {
        let leader = values
            .iter()
            .copied()
            .max_by(|left, right| left.abs().total_cmp(&right.abs()))
            .unwrap_or_default();
        let median = median_f64(values).unwrap_or_default();
        0.65 * leader + 0.35 * median
    };
    let persistence = blend(&mut family_persistence);
    let flip = blend(&mut family_flips);
    let transition_at_ns = transitions
        .into_iter()
        .filter(|(_, family_flip)| flip != 0.0 && family_flip.signum() == flip.signum())
        .map(|(at_ns, _)| at_ns)
        .max();
    FlowPhaseEvidence {
        persistence,
        flip,
        transition_at_ns,
    }
}

fn adverse_kalshi_trade_count_after(
    trades: &VecDeque<TradePoint>,
    outcome: Outcome,
    after_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> usize {
    trades
        .iter()
        .filter(|trade| {
            event_is_fresh_after(trade.at_ns, after_ns, now_ns, max_age_ns)
                && kalshi_trade_direction(trade, outcome) < 0.0
        })
        .count()
}

fn adverse_book_delta_count_after(
    deltas: &VecDeque<BookDeltaPoint>,
    outcome: Outcome,
    after_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> usize {
    deltas
        .iter()
        .filter(|delta| {
            let side = if delta.outcome == outcome {
                1_i64
            } else {
                -1_i64
            };
            event_is_fresh_after(delta.at_ns, after_ns, now_ns, max_age_ns)
                && side.saturating_mul(delta.quantity_delta.signum()) < 0
        })
        .count()
}

fn adverse_external_event_count_after(
    venues: &BTreeMap<String, VenueState>,
    trades: &BTreeMap<String, VecDeque<ExternalTradePoint>>,
    books: &BTreeMap<String, VecDeque<ExternalBookPoint>>,
    outcome: Outcome,
    after_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> usize {
    let direction = if outcome == Outcome::Yes { 1.0 } else { -1.0 };
    let mut adverse_events = BTreeSet::<(String, u64)>::new();
    for (source_id, venue) in venues {
        for point in &venue.returns {
            if event_is_fresh_after(point.at_ns, after_ns, now_ns, max_age_ns)
                && direction * point.value < 0.0
            {
                adverse_events.insert((source_id.clone(), point.at_ns));
            }
        }
    }
    for (source_id, source_trades) in trades {
        for trade in source_trades {
            if event_is_fresh_after(trade.at_ns, after_ns, now_ns, max_age_ns)
                && direction * trade.signed_quantity < 0.0
            {
                adverse_events.insert((source_id.clone(), trade.at_ns));
            }
        }
    }
    for (source_id, source_books) in books {
        for book in source_books {
            let event_score = if book.coherent_price_return == 0.0 {
                book.pressure.unwrap_or_default()
            } else {
                book.coherent_price_return + 0.35 * book.pressure.unwrap_or_default()
            };
            if event_is_fresh_after(book.at_ns, after_ns, now_ns, max_age_ns)
                && direction * event_score < 0.0
            {
                adverse_events.insert((source_id.clone(), book.at_ns));
            }
        }
    }
    adverse_events.len()
}

fn external_evidence_after(
    venues: &BTreeMap<String, VenueState>,
    trades: &BTreeMap<String, VecDeque<ExternalTradePoint>>,
    books: &BTreeMap<String, VecDeque<ExternalBookPoint>>,
    outcome: Outcome,
    after_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> (f64, usize) {
    let direction = if outcome == Outcome::Yes { 1.0 } else { -1.0 };
    let mut source_scores = BTreeMap::<String, (f64, usize)>::new();
    for (source_id, venue) in venues {
        let recent = venue
            .returns
            .iter()
            .filter(|point| event_is_fresh_after(point.at_ns, after_ns, now_ns, max_age_ns))
            .collect::<Vec<_>>();
        let scale = provider_baseline_return_scale(venue, now_ns, max_age_ns);
        let latest_return_direction = recent
            .iter()
            .rev()
            .find(|point| point.value != 0.0)
            .map_or(0.0, |point| point.value.signum());
        let return_score = if recent.is_empty() || scale <= 0.0 {
            0.0
        } else {
            recent
                .iter()
                .rev()
                .skip_while(|point| point.value == 0.0)
                .take_while(|point| point.value.signum() == latest_return_direction)
                .map(|point| {
                    let age = now_ns.saturating_sub(point.at_ns) as f64 / 1_000_000_000.0;
                    point.value / (scale * (1.0 + age))
                })
                .sum::<f64>()
                .clamp(-4.0, 4.0)
        };
        let source_trades = trades.get(source_id);
        let (signed_flow, total_flow, _) = source_trades.map_or((0.0, 0.0, 0), |points| {
            trailing_external_flow(points, after_ns, now_ns, max_age_ns)
        });
        let flow_score = if total_flow > 0.0 {
            (signed_flow / total_flow).clamp(-1.0, 1.0)
        } else {
            0.0
        };
        let (book_score, _, _) = books.get(source_id).map_or((0.0, 0, 0), |events| {
            external_book_pressure(events, now_ns, max_age_ns, after_ns)
        });
        let (book_move, _, _) = books.get(source_id).map_or((0.0, 0, 0), |events| {
            external_book_move(events, now_ns, max_age_ns, after_ns, scale)
        });
        // One raw provider update can contribute both a return and a book
        // feature (or both a return and a trade-flow feature). Count its
        // receive identity once so one packet cannot masquerade as repeated
        // post-peak evidence in telemetry or lifecycle attribution.
        let event_count = recent
            .iter()
            .map(|point| point.at_ns)
            .chain(source_trades.into_iter().flat_map(|points| {
                points
                    .iter()
                    .filter(|point| event_is_fresh_after(point.at_ns, after_ns, now_ns, max_age_ns))
                    .map(|point| point.at_ns)
            }))
            .chain(books.get(source_id).into_iter().flat_map(|points| {
                points
                    .iter()
                    .filter(|point| event_is_fresh_after(point.at_ns, after_ns, now_ns, max_age_ns))
                    .map(|point| point.at_ns)
            }))
            .collect::<BTreeSet<_>>()
            .len();
        if event_count > 0 {
            source_scores.insert(
                source_id.clone(),
                (
                    if return_score == 0.0 {
                        book_move
                    } else {
                        return_score
                    } + 0.65 * flow_score
                        + 0.35 * book_score,
                    event_count,
                ),
            );
        }
    }
    for (source_id, points) in trades {
        if source_scores.contains_key(source_id) {
            continue;
        }
        let (signed, total, count) = trailing_external_flow(points, after_ns, now_ns, max_age_ns);
        if count > 0 && total > 0.0 {
            source_scores.insert(
                source_id.clone(),
                ((signed / total).clamp(-1.0, 1.0), count),
            );
        }
    }
    let event_count = source_scores
        .values()
        .map(|(_, count)| *count)
        .fold(0_usize, usize::saturating_add);
    let mut families = BTreeMap::<String, Vec<f64>>::new();
    for (source_id, (score, _)) in source_scores {
        families
            .entry(provider_family(&source_id))
            .or_default()
            .push(direction * score);
    }
    let family_scores = families
        .into_values()
        .map(|mut values| median_f64(&mut values).unwrap_or_default())
        .collect::<Vec<_>>();
    if family_scores.is_empty() {
        return (0.0, event_count);
    }
    let leader = family_scores
        .iter()
        .copied()
        .max_by(|left, right| left.abs().total_cmp(&right.abs()))
        .unwrap_or_default();
    let mut family_scores_for_median = family_scores;
    let median = median_f64(&mut family_scores_for_median).unwrap_or_default();
    (0.65 * leader + 0.35 * median, event_count)
}

fn external_evidence(
    venues: &BTreeMap<String, VenueState>,
    trades: &BTreeMap<String, VecDeque<ExternalTradePoint>>,
    books: &BTreeMap<String, VecDeque<ExternalBookPoint>>,
    now_ns: u64,
    max_age_ns: u64,
    current_yes_bid_raw: Option<i64>,
    kalshi_scale_micros: i64,
) -> AssetEvidence {
    let (providers, return_scale) = provider_contributions(
        venues,
        trades,
        books,
        now_ns,
        max_age_ns,
        current_yes_bid_raw,
        kalshi_scale_micros,
    );
    let mut families = BTreeMap::<String, (Vec<f64>, Vec<f64>, Vec<f64>)>::new();
    for provider in &providers {
        let family = families.entry(provider.provider.clone()).or_default();
        if provider.normalized_impulse != 0.0 {
            family.0.push(provider.normalized_impulse);
        }
        if provider.genuine_trade_flow != 0.0 {
            family.1.push(provider.genuine_trade_flow);
        }
        if provider.book_pressure != 0.0 {
            family.2.push(provider.book_pressure);
        }
    }
    let family_evidence = families
        .into_iter()
        .map(|(family, (mut impulses, mut flows, mut books))| {
            (
                family,
                median_f64(&mut impulses).unwrap_or_default(),
                median_f64(&mut flows).unwrap_or_default(),
                median_f64(&mut books).unwrap_or_default(),
            )
        })
        .collect::<Vec<_>>();
    let mut impulses = family_evidence
        .iter()
        .map(|(_, impulse, _, _)| *impulse)
        .filter(|value| *value != 0.0)
        .collect::<Vec<_>>();
    let median_impulse = median_f64(&mut impulses).unwrap_or_default();
    let leader_impulse = family_evidence
        .iter()
        .map(|(_, impulse, _, _)| *impulse)
        .max_by(|left, right| left.abs().total_cmp(&right.abs()))
        .unwrap_or_default();
    // One timely provider can lead. Agreement strengthens it continuously,
    // but no fixed venue count or unanimity condition exists.
    let impulse = 0.65 * leader_impulse + 0.35 * median_impulse;
    let aggregate_direction = family_evidence
        .iter()
        .map(|(_, impulse, flow, book)| impulse + 0.5 * flow + 0.25 * book)
        .sum::<f64>()
        .signum();
    let breadth = family_evidence
        .iter()
        .filter(|(_, impulse, flow, book)| {
            let directional = impulse + 0.5 * flow + 0.25 * book;
            directional != 0.0 && directional.signum() == aggregate_direction
        })
        .count();
    let dispersion = if family_evidence.is_empty() {
        0.0
    } else {
        family_evidence
            .iter()
            .map(|(_, family_impulse, _, _)| (*family_impulse - impulse).abs())
            .sum::<f64>()
            / family_evidence.len() as f64
    };
    let mut flows = family_evidence
        .iter()
        .map(|(_, _, flow, _)| *flow)
        .filter(|value| *value != 0.0)
        .collect::<Vec<_>>();
    let mut book_pressures = family_evidence
        .iter()
        .map(|(_, _, _, book)| *book)
        .filter(|value| *value != 0.0)
        .collect::<Vec<_>>();
    let median_flow = median_f64(&mut flows).unwrap_or_default();
    let leader_flow = family_evidence
        .iter()
        .map(|(_, _, flow, _)| *flow)
        .max_by(|left, right| left.abs().total_cmp(&right.abs()))
        .unwrap_or_default();
    let median_book_pressure = median_f64(&mut book_pressures).unwrap_or_default();
    let leader_book_pressure = family_evidence
        .iter()
        .map(|(_, _, _, book)| *book)
        .max_by(|left, right| left.abs().total_cmp(&right.abs()))
        .unwrap_or_default();
    AssetEvidence {
        impulse,
        trade_flow: 0.65 * leader_flow + 0.35 * median_flow,
        book_pressure: 0.65 * leader_book_pressure + 0.35 * median_book_pressure,
        flow_persistence: 0.0,
        flow_flip: 0.0,
        flow_transition_at_ns: None,
        reference: 0.0,
        basis: 0.0,
        basis_family_share: 0.0,
        specialist: 0.0,
        breadth,
        dispersion,
        return_scale,
        providers,
        specialists: Vec::new(),
    }
}

fn usdt_provider_family_share(providers: &[ProviderContribution]) -> f64 {
    let mut families = BTreeMap::<String, (usize, usize)>::new();
    for provider in providers
        .iter()
        .filter(|provider| is_underlying_source(&provider.source_id))
    {
        let counts = families.entry(provider.provider.clone()).or_default();
        counts.1 = counts.1.saturating_add(1);
        if provider.source_id.to_ascii_lowercase().contains("usdt") {
            counts.0 = counts.0.saturating_add(1);
        }
    }
    if families.is_empty() {
        return 0.0;
    }
    let family_count = families.len() as f64;
    families
        .into_values()
        .map(|(usdt, total)| usdt as f64 / total.max(1) as f64)
        .sum::<f64>()
        / family_count
}

#[derive(Debug, Default)]
struct SourceFlow {
    signed: f64,
    total: f64,
    count: usize,
    last_received_ns: u64,
    source_time_ms: Option<i64>,
    last_price: Option<f64>,
}

fn provider_contributions(
    venues: &BTreeMap<String, VenueState>,
    trades: &BTreeMap<String, VecDeque<ExternalTradePoint>>,
    books: &BTreeMap<String, VecDeque<ExternalBookPoint>>,
    now_ns: u64,
    max_age_ns: u64,
    current_yes_bid_raw: Option<i64>,
    kalshi_scale_micros: i64,
) -> (Vec<ProviderContribution>, f64) {
    // Estimate a typical move per source first, then take the cross-source
    // median. Otherwise a high-message-rate venue supplies most samples and
    // silently defines the scale for every other provider.
    let mut source_scales = venues
        .iter()
        .filter(|(source_id, _)| is_underlying_source(source_id))
        .map(|(_, venue)| provider_baseline_return_scale(venue, now_ns, max_age_ns))
        .filter(|scale| *scale > 0.0)
        .collect::<Vec<_>>();
    // This cross-provider scale is used only for the official underlying
    // reference. Every venue and prediction instrument below is normalized by
    // its own observed scale so unlike instruments cannot dominate merely
    // because their natural price units differ.
    let return_scale = median_f64(&mut source_scales).unwrap_or_default();
    let mut source_flow = BTreeMap::<String, SourceFlow>::new();
    for (source_id, source_trades) in trades {
        let mut flow = SourceFlow::default();
        let mut latest_direction = 0.0_f64;
        for (index, trade) in source_trades.iter().rev().enumerate() {
            let age_ns = now_ns.saturating_sub(trade.at_ns);
            if age_ns > max_age_ns {
                continue;
            }
            if trade.signed_quantity == 0.0 {
                continue;
            }
            if latest_direction == 0.0 {
                latest_direction = trade.signed_quantity.signum();
                flow.last_received_ns = trade.at_ns;
                flow.source_time_ms = trade.source_time_ms;
                flow.last_price = Some(trade.price);
            } else if trade.signed_quantity.signum() != latest_direction {
                break;
            }
            let age = age_ns as f64 / 1_000_000_000.0;
            // Only the newest uninterrupted aggressive-flow run defines the
            // current phase. Earlier opposite flow remains stored for scale
            // and audit, but cannot drown the first prints of a new turn.
            let recency = 1.0 / ((1.0 + index as f64) * (1.0 + age));
            flow.signed += trade.signed_quantity * recency;
            flow.total += trade.signed_quantity.abs() * recency;
            flow.count = flow.count.saturating_add(1);
        }
        if flow.count > 0 {
            source_flow.insert(source_id.clone(), flow);
        }
    }
    let mut providers = Vec::new();
    let mut represented_sources = BTreeSet::new();
    for (source_id, venue) in venues {
        let provider_return_scale = provider_baseline_return_scale(venue, now_ns, max_age_ns);
        let price_impulse_received_at_ns = venue.last_price_change_ns;
        let trade_flow_received_at_ns = source_flow
            .get(source_id)
            .map_or(0, |flow| flow.last_received_ns);
        let (recent_book_pressure, recent_book_event_count, book_change_received_at_ns) =
            books.get(source_id).map_or((0.0, 0, 0), |events| {
                external_book_pressure(events, now_ns, max_age_ns, 0)
            });
        let (book_move_impulse, _, book_move_received_at_ns) =
            books.get(source_id).map_or((0.0, 0, 0), |events| {
                external_book_move(events, now_ns, max_age_ns, 0, provider_return_scale)
            });
        // `received_at_ns` describes the freshness of the provider
        // observation itself. Component clocks below separately determine
        // whether a directional price/flow/book event is new enough to lead;
        // an unchanged fresh book must remain visible in telemetry without
        // refreshing an old directional impulse.
        let feature_received_ns = venue.last_received_ns.max(trade_flow_received_at_ns);
        if feature_received_ns == 0 {
            continue;
        }
        let age_ns = now_ns.saturating_sub(feature_received_ns);
        if age_ns > max_age_ns {
            continue;
        }
        let recent = venue
            .returns
            .iter()
            .filter(|point| now_ns.saturating_sub(point.at_ns) <= max_age_ns)
            .copied()
            .collect::<Vec<_>>();
        // Phase direction comes from the newest uninterrupted run, not a sum
        // that can let the completed prior leg bury the first reversal event.
        // Older events remain in `recent` for robust scale and dispersion.
        let latest_direction = recent
            .iter()
            .rev()
            .find(|point| point.value != 0.0)
            .map_or(0.0, |point| point.value.signum());
        let aggregate = recent
            .iter()
            .rev()
            .skip_while(|point| point.value == 0.0)
            .take_while(|point| point.value.signum() == latest_direction)
            .fold(0.0, |sum, point| {
                let point_age = now_ns.saturating_sub(point.at_ns) as f64 / 1_000_000_000.0;
                sum + point.value / (1.0 + point_age)
            });
        let scale = if aggregate != 0.0 && provider_return_scale > 0.0 {
            provider_return_scale
        } else {
            aggregate.abs()
        };
        let normalized = if aggregate.is_finite() && aggregate != 0.0 {
            (aggregate / scale.max(f64::MIN_POSITIVE)).clamp(-4.0, 4.0)
        } else {
            0.0
        };
        let directional_return_run = trailing_return_run(&recent);
        let anchor = recent
            .iter()
            .find(|point| point.value.signum() == aggregate.signum())
            .and_then(|point| point.kalshi_yes_bid_raw);
        let kalshi_response_micros = current_yes_bid_raw
            .zip(anchor)
            .map_or(0, |(current, origin)| current.saturating_sub(origin));
        let incorporated_same_direction = kalshi_response_micros != 0
            && (kalshi_response_micros as f64).signum() == normalized.signum();
        let unincorporated_fraction = if incorporated_same_direction {
            1.0 / (1.0
                + kalshi_response_micros.unsigned_abs() as f64 / kalshi_scale_micros.max(1) as f64)
        } else {
            1.0
        };
        let provider = provider_family(source_id);
        let flow = source_flow.get(source_id);
        let genuine_trade_flow = flow
            .and_then(|flow| (flow.total > 0.0).then_some(flow.signed / flow.total))
            .unwrap_or_default()
            .clamp(-1.0, 1.0);
        let resting_book_pressure = match (venue.bid_quantity, venue.ask_quantity) {
            (Some(bid), Some(ask))
                if bid.is_finite()
                    && ask.is_finite()
                    && bid >= 0.0
                    && ask >= 0.0
                    && bid + ask > 0.0 =>
            {
                ((bid - ask) / (bid + ask)).clamp(-1.0, 1.0)
            }
            _ => 0.0,
        };
        let book_quantity_change_pressure = recent_book_pressure;
        let book_pressure =
            (0.6 * resting_book_pressure + 0.4 * book_quantity_change_pressure).clamp(-1.0, 1.0);
        let candidate = ProviderContribution {
            provider: provider.clone(),
            source_id: source_id.clone(),
            source_time_ms: if venue.last_received_ns
                >= flow.map_or(0, |item| item.last_received_ns)
            {
                venue.last_source_time_ms
            } else {
                flow.and_then(|item| item.source_time_ms)
            },
            received_at_ns: feature_received_ns,
            age_ms: age_ns / 1_000_000,
            price_impulse_received_at_ns,
            trade_flow_received_at_ns,
            book_move_received_at_ns,
            book_change_received_at_ns,
            last_price: flow.and_then(|item| item.last_price).or(venue.last_price),
            last_bid: venue.last_bid,
            last_ask: venue.last_ask,
            reported_reliability: None,
            // Kalshi beginning to respond is evidence that the provider move
            // mattered, not a reason to subtract the provider signal while the
            // executable leg is still progressing. Response state remains
            // explicit telemetry; ordinary receive-time decay retires stale
            // leadership.
            normalized_impulse: normalized,
            directional_return_run,
            genuine_trade_flow,
            recent_trade_count: flow.map_or(0, |item| item.count),
            bid_quantity: venue.bid_quantity,
            ask_quantity: venue.ask_quantity,
            book_move_impulse,
            book_quantity_change_pressure,
            recent_book_event_count,
            book_pressure,
            kalshi_response_micros,
            unincorporated_fraction,
        };
        represented_sources.insert(source_id.clone());
        providers.push(candidate);
    }
    for (source_id, flow) in source_flow {
        if represented_sources.contains(&source_id)
            || flow.total <= 0.0
            || now_ns.saturating_sub(flow.last_received_ns) > max_age_ns
        {
            continue;
        }
        providers.push(ProviderContribution {
            provider: provider_family(&source_id),
            source_id,
            source_time_ms: flow.source_time_ms,
            received_at_ns: flow.last_received_ns,
            age_ms: now_ns.saturating_sub(flow.last_received_ns) / 1_000_000,
            price_impulse_received_at_ns: 0,
            trade_flow_received_at_ns: flow.last_received_ns,
            book_move_received_at_ns: 0,
            book_change_received_at_ns: 0,
            last_price: flow.last_price,
            last_bid: None,
            last_ask: None,
            reported_reliability: None,
            normalized_impulse: 0.0,
            directional_return_run: 0,
            genuine_trade_flow: (flow.signed / flow.total).clamp(-1.0, 1.0),
            recent_trade_count: flow.count,
            bid_quantity: None,
            ask_quantity: None,
            book_move_impulse: 0.0,
            book_quantity_change_pressure: 0.0,
            recent_book_event_count: 0,
            book_pressure: 0.0,
            kalshi_response_micros: 0,
            unincorporated_fraction: 1.0,
        });
    }
    providers.sort_by(|left, right| left.source_id.cmp(&right.source_id));
    (providers, return_scale)
}

fn normalized_log_impulse(
    current: Option<f64>,
    previous: Option<f64>,
    observed_return_scale: f64,
) -> f64 {
    match (current, previous) {
        (Some(current), Some(previous)) if current > 0.0 && previous > 0.0 => {
            let raw = (current / previous).ln();
            let scale = if observed_return_scale > 0.0 {
                observed_return_scale
            } else {
                raw.abs()
            };
            (raw / scale.max(f64::MIN_POSITIVE)).clamp(-4.0, 4.0)
        }
        _ => 0.0,
    }
}

fn observed_return_scale(venue: &VenueState, now_ns: u64, max_age_ns: u64) -> f64 {
    let mut returns = venue
        .returns
        .iter()
        .filter(|point| now_ns.saturating_sub(point.at_ns) <= max_age_ns)
        .map(|point| point.value.abs())
        .filter(|value| *value > 0.0 && value.is_finite())
        .collect::<Vec<_>>();
    median_f64(&mut returns).unwrap_or_default()
}

fn provider_baseline_return_scale(venue: &VenueState, now_ns: u64, max_age_ns: u64) -> f64 {
    let recent = venue
        .returns
        .iter()
        .filter(|point| {
            point.at_ns <= now_ns
                && now_ns.saturating_sub(point.at_ns) <= max_age_ns
                && point.value != 0.0
                && point.value.is_finite()
        })
        .collect::<Vec<_>>();
    let Some(latest_direction) = recent.last().map(|point| point.value.signum()) else {
        return 0.0;
    };
    let current_run_len = recent
        .iter()
        .rev()
        .take_while(|point| point.value.signum() == latest_direction)
        .count();
    let baseline_end = recent.len().saturating_sub(current_run_len);
    let mut completed_returns = recent[..baseline_end]
        .iter()
        .map(|point| point.value.abs())
        .collect::<Vec<_>>();
    let completed_scale = median_f64(&mut completed_returns).unwrap_or_default();
    if completed_scale > 0.0 {
        completed_scale
    } else {
        // A new connection with no completed run has no causal pre-move noise
        // sample. Fall back to the observed scale instead of inventing one;
        // genuine flow/book structure can still make the first move eligible.
        observed_return_scale(venue, now_ns, max_age_ns)
    }
}

fn coherent_log_move(
    previous_bid: Option<f64>,
    current_bid: Option<f64>,
    previous_ask: Option<f64>,
    current_ask: Option<f64>,
) -> f64 {
    let log_move = |previous: Option<f64>, current: Option<f64>| {
        previous.zip(current).map_or(0.0, |(previous, current)| {
            if previous.is_finite() && current.is_finite() && previous > 0.0 && current > 0.0 {
                (current / previous).ln()
            } else {
                0.0
            }
        })
    };
    let bid_move = log_move(previous_bid, current_bid);
    let ask_move = log_move(previous_ask, current_ask);
    if bid_move == 0.0 {
        ask_move
    } else if ask_move == 0.0 {
        bid_move
    } else if bid_move.signum() == ask_move.signum() {
        bid_move.signum() * bid_move.abs().min(ask_move.abs())
    } else {
        0.0
    }
}

fn specialist_evidence(
    market: &CausalMarketState,
    max_age_ns: u64,
) -> (f64, Vec<SpecialistContribution>) {
    let mut contributions = Vec::new();
    for source in market.sources.values() {
        if source.status != SourceStatus::Ready
            || market.now_ns.saturating_sub(source.received_at_ns) > max_age_ns
        {
            continue;
        }
        match &source.value {
            SourceValue::Flow {
                signed_intensity,
                impact_efficiency,
            } if signed_intensity.is_finite() && impact_efficiency.is_finite() => {
                // Current Flow producers measure Solana slot throughput and
                // fee/conflict conditions. Those observations can describe
                // reliability or volatility, but they have no truthful
                // directional mapping to a SOL binary-contract side.
                let contribution = 0.0;
                contributions.push(SpecialistContribution {
                    source_id: source.source_id.clone(),
                    age_ms: source.age_ms(market.now_ns),
                    observed_role: if source.source_id == "solana-leader-state" {
                        "slot_throughput_and_leader_reliability_context".to_owned()
                    } else if source.source_id == "solana-fee-conflict-state" {
                        "priority_fee_change_and_conflict_context".to_owned()
                    } else {
                        "non_price_flow_context".to_owned()
                    },
                    primary_value: *signed_intensity,
                    secondary_value: *impact_efficiency,
                    tertiary_value: 0.0,
                    directional_authority: false,
                    signed_contribution: contribution,
                });
            }
            SourceValue::Route {
                best_margin,
                capacity,
                defect,
            } if best_margin.is_finite() && capacity.is_finite() && defect.is_finite() => {
                // Route capacity/defect has no inherent YES/NO sign. Retain
                // its observed availability for telemetry, but never invent a
                // directional vote from a positive margin.
                contributions.push(SpecialistContribution {
                    source_id: source.source_id.clone(),
                    age_ms: source.age_ms(market.now_ns),
                    observed_role:
                        "route_capacity_and_defect_context; quote_price_is_tracked_separately"
                            .to_owned(),
                    primary_value: *best_margin,
                    secondary_value: *capacity,
                    tertiary_value: *defect,
                    directional_authority: false,
                    signed_contribution: 0.0,
                });
            }
            SourceValue::Rpc {
                processed_slot,
                confirmed_slot,
                finalized_slot,
                commitment,
                ..
            } if commitment.is_finite() => {
                // Commitment is readiness context, not directional evidence.
                contributions.push(SpecialistContribution {
                    source_id: source.source_id.clone(),
                    age_ms: source.age_ms(market.now_ns),
                    observed_role: "rpc_commitment_and_slot_lag_context".to_owned(),
                    primary_value: *commitment,
                    secondary_value: processed_slot.saturating_sub(*confirmed_slot) as f64,
                    tertiary_value: confirmed_slot.saturating_sub(*finalized_slot) as f64,
                    directional_authority: false,
                    signed_contribution: 0.0,
                });
            }
            _ => {}
        }
    }
    (0.0, contributions)
}

fn adaptive_floor(metrics: &LegMetrics) -> f64 {
    metrics.noise_scale_micros.max(1) as f64
}

fn latest_structured_provider_lead_at_after(
    providers: &[ProviderContribution],
    causal_cut_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> Option<u64> {
    providers
        .iter()
        .filter(|provider| {
            provider.received_at_ns <= now_ns
                && now_ns.saturating_sub(provider.received_at_ns) <= max_age_ns
        })
        .map(|provider| provider.provider.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter_map(|family| {
            provider_family_structured_lead_at_after(providers, family, causal_cut_ns)
        })
        .max()
}

fn structured_provider_family_count_at_after(
    providers: &[ProviderContribution],
    causal_cut_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> usize {
    providers
        .iter()
        .filter(|provider| {
            provider.received_at_ns <= now_ns
                && now_ns.saturating_sub(provider.received_at_ns) <= max_age_ns
        })
        .map(|provider| provider.provider.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|family| {
            provider_family_structured_lead_at_after(providers, family, causal_cut_ns).is_some()
        })
        .count()
}

fn strongest_structured_provider_support_at_after(
    providers: &[ProviderContribution],
    causal_cut_ns: u64,
    now_ns: u64,
    max_age_ns: u64,
) -> f64 {
    providers
        .iter()
        .filter(|provider| {
            provider.received_at_ns <= now_ns
                && now_ns.saturating_sub(provider.received_at_ns) <= max_age_ns
                && provider_contributes_to_structured_family(provider, providers, causal_cut_ns)
        })
        .map(|provider| {
            let price = provider
                .normalized_impulse
                .max(provider.book_move_impulse)
                .max(0.0);
            let flow = 0.65 * provider.genuine_trade_flow.max(0.0);
            let book = 0.35
                * provider
                    .book_quantity_change_pressure
                    .max(provider.book_pressure)
                    .max(0.0);
            // Use the strongest independently measured component. Summing all
            // views of one packet would overstate a provider; requiring their
            // consensus would recreate the gate this path is meant to remove.
            price.max(flow).max(book)
        })
        .max_by(f64::total_cmp)
        .unwrap_or_default()
}

fn provider_contributes_to_structured_family(
    provider: &ProviderContribution,
    providers: &[ProviderContribution],
    causal_cut_ns: u64,
) -> bool {
    if provider_family_structured_lead_at_after(providers, &provider.provider, causal_cut_ns)
        .is_none()
    {
        return false;
    }
    provider_structured_lead_at_after(provider, causal_cut_ns).is_some()
        || (provider.normalized_impulse > 0.0
            && provider.price_impulse_received_at_ns > causal_cut_ns)
        || (provider.book_move_impulse > 0.0 && provider.book_move_received_at_ns > causal_cut_ns)
        || (provider.genuine_trade_flow > 0.0 && provider.trade_flow_received_at_ns > causal_cut_ns)
        || (provider.book_quantity_change_pressure > 0.0
            && provider.book_change_received_at_ns > causal_cut_ns)
}

fn provider_family_structured_lead_at_after(
    providers: &[ProviderContribution],
    family: &str,
    causal_cut_ns: u64,
) -> Option<u64> {
    let mut latest_independent: Option<u64> = None;
    let mut latest_price: Option<u64> = None;
    let mut latest_flow: Option<u64> = None;
    let mut latest_book: Option<u64> = None;
    for provider in providers
        .iter()
        .filter(|provider| provider.provider == family)
    {
        latest_independent =
            latest_independent.max(provider_structured_lead_at_after(provider, causal_cut_ns));
        if provider.normalized_impulse > 0.0
            && provider.price_impulse_received_at_ns > causal_cut_ns
        {
            latest_price = latest_price.max(Some(provider.price_impulse_received_at_ns));
        }
        if provider.book_move_impulse > 0.0 && provider.book_move_received_at_ns > causal_cut_ns {
            latest_price = latest_price.max(Some(provider.book_move_received_at_ns));
        }
        if provider.genuine_trade_flow > 0.0 && provider.trade_flow_received_at_ns > causal_cut_ns {
            latest_flow = latest_flow.max(Some(provider.trade_flow_received_at_ns));
        }
        if provider.book_quantity_change_pressure > 0.0
            && provider.book_change_received_at_ns > causal_cut_ns
        {
            latest_book = latest_book.max(Some(provider.book_change_received_at_ns));
        }
    }
    let combined = match (latest_price, latest_flow.or(latest_book)) {
        (Some(price_at), Some(confirm_at)) => Some(price_at.max(confirm_at)),
        _ => None,
    };
    latest_independent.max(combined)
}

fn provider_structured_lead_at_after(
    provider: &ProviderContribution,
    causal_cut_ns: u64,
) -> Option<u64> {
    let fresh_price_move = provider.price_impulse_received_at_ns > causal_cut_ns;
    let fresh_trade_flow = provider.trade_flow_received_at_ns > causal_cut_ns;
    let fresh_book_move = provider.book_move_received_at_ns > causal_cut_ns;
    let fresh_book_change = provider.book_change_received_at_ns > causal_cut_ns;
    let directional_price_impulse = if provider.normalized_impulse == 0.0 {
        provider.book_move_impulse
    } else {
        provider.normalized_impulse
    };
    let price_move_with_structure = directional_price_impulse > 0.0
        && (fresh_price_move || fresh_book_move)
        && (provider.directional_return_run >= 2
            // A single coherent move that is large relative to this
            // provider's own observed scale is structure too. Requiring a
            // second venue tick here would discard the early-lead advantage.
            || directional_price_impulse >= 2.0
            || provider.genuine_trade_flow > 0.0
            || provider.book_quantity_change_pressure > 0.0);
    let repeated_aggressive_flow =
        provider.genuine_trade_flow > 0.0 && provider.recent_trade_count >= 2 && fresh_trade_flow;
    let advancing_book_confirms_price = directional_price_impulse > 0.0
        && provider.book_quantity_change_pressure > 0.0
        && (fresh_price_move || fresh_book_move || fresh_book_change);
    let mut latest = 0_u64;
    if price_move_with_structure {
        latest = latest.max(provider.price_impulse_received_at_ns);
        latest = latest.max(provider.book_move_received_at_ns);
    }
    if repeated_aggressive_flow {
        latest = latest.max(provider.trade_flow_received_at_ns);
    }
    if advancing_book_confirms_price {
        latest = latest
            .max(provider.price_impulse_received_at_ns)
            .max(provider.book_move_received_at_ns)
            .max(provider.book_change_received_at_ns);
    }
    (latest > causal_cut_ns).then_some(latest)
}

fn trailing_return_run(recent: &[VenueReturnPoint]) -> i8 {
    let Some(latest) = recent.last() else {
        return 0;
    };
    let sign = latest.value.signum();
    if sign == 0.0 {
        return 0;
    }
    let count = recent
        .iter()
        .rev()
        .take_while(|point| point.value.signum() == sign)
        .count()
        .min(i8::MAX as usize) as i8;
    if sign > 0.0 { count } else { -count }
}

fn transition_causes(metrics: &LegMetrics, primary: &str) -> Vec<String> {
    let mut causes = vec![primary.to_owned()];
    if metrics.fast_move_micros != 0 || metrics.medium_move_micros != 0 {
        causes.push("kalshi_path:velocity_acceleration".to_owned());
    }
    if metrics.kalshi_trade_flow != 0.0 {
        causes.push("kalshi_trades:genuine_aggressor_flow".to_owned());
    }
    if metrics.kalshi_trade_impact != 0.0 {
        causes.push("kalshi_trades:observed_impact_response".to_owned());
    }
    if metrics.depth_pressure != 0.0 {
        causes.push("kalshi_ladder:depletion_replenishment".to_owned());
    }
    if metrics.replenishment_pressure != 0.0 {
        causes.push("kalshi_ladder:measured_replenishment_direction".to_owned());
    }
    if metrics.external_impulse != 0.0 {
        causes.push("external_sources:provider_specific_lead".to_owned());
    }
    if metrics.external_trade_flow != 0.0 {
        causes.push("external_sources:genuine_trade_flow".to_owned());
    }
    if metrics.external_book_pressure != 0.0 {
        causes.push("external_sources:measured_book_quantity_pressure".to_owned());
    }
    if metrics.provider_flow_persistence != 0.0 {
        causes.push("external_sources:provider_flow_persistence_with_receive_age_decay".to_owned());
    }
    if metrics.provider_flow_flip != 0.0 {
        causes.push("external_sources:newest_flow_run_flip".to_owned());
    }
    if metrics.completed_prior_run_steps > 0 {
        causes.push("kalshi_path:completed_prior_directional_run".to_owned());
    }
    if metrics.reference_impulse != 0.0 {
        causes.push("official_reference:contextual_impulse".to_owned());
    }
    if metrics.basis_impulse != 0.0 {
        causes.push("usd_usdt_basis:contextual_impulse".to_owned());
    }
    if metrics.specialist_impulse != 0.0 {
        causes.push("optional_specialist:observed_contribution".to_owned());
    }
    causes
}

fn provider_family(source_id: &str) -> String {
    let logical = source_id
        .split('/')
        .nth(1)
        .unwrap_or(source_id)
        .to_ascii_lowercase();
    if logical.starts_with("gemini-") && logical.contains("-predictions") {
        return "gemini-prediction".to_owned();
    }
    if logical == "kalshi-cfbenchmarks-brti" {
        return "cfbenchmarks-reference".to_owned();
    }
    if logical == "kalshi-pyth-btcusd" {
        return "pyth-reference".to_owned();
    }
    for (prefix, family) in [
        ("coinbase", "coinbase"),
        ("crypto-com", "crypto-com"),
        ("binance-us", "binance-us"),
        ("lmax-digital", "lmax-digital"),
        ("paxos", "paxos"),
    ] {
        if logical.starts_with(prefix) {
            return family.to_owned();
        }
    }
    logical.split('-').next().unwrap_or("unknown").to_owned()
}

fn is_underlying_source(source_id: &str) -> bool {
    let lower = source_id.to_ascii_lowercase();
    !lower.contains("kalshi")
        && !lower.contains("prediction")
        && !lower.contains("control")
        && !lower.contains("discovery")
        && !lower.contains("lifecycle")
        && !lower.contains("private")
        && !lower.contains("derivative-basket")
}

fn is_supplemental_reference_source(source_id: &str) -> bool {
    let lower = source_id.to_ascii_lowercase();
    lower.contains("/kalshi-cfbenchmarks-brti/") || lower.contains("/kalshi-pyth-btcusd/")
}

fn is_directional_public_source(source_id: &str) -> bool {
    is_underlying_source(source_id)
        || is_supplemental_reference_source(source_id)
        || (source_id.contains("/gemini-")
            && source_id.contains("-predictions/")
            && source_id.split('/').count() >= 4)
}

fn is_intended_directional_source_id(source_id: &str) -> bool {
    is_directional_public_source(source_id)
        || (source_id.contains("/gemini-")
            && source_id.contains("-predictions/")
            && source_id.split('/').count() >= 3)
}

fn is_optional_specialist_source_id(source_id: &str) -> bool {
    matches!(
        source_id,
        "solana-mainnet-rpc"
            | "solana-leader-state"
            | "solana-fee-conflict-state"
            | "solana-clmm-route"
            | "solana-dlmm-route"
            | "route-quotes"
    )
}

fn explicitly_non_authoritative_sources(market: &CausalMarketState) -> Vec<String> {
    market
        .sources
        .values()
        .filter(|source| {
            let lower = source.source_id.to_ascii_lowercase();
            (lower.contains("prediction")
                && !is_directional_public_source(&source.source_id)
                && !matches!(&source.value, SourceValue::Heartbeat))
                || lower.contains("control")
                || lower.contains("discovery")
                || lower.contains("derivative-basket")
                || matches!(
                    &source.value,
                    SourceValue::Rpc { .. } | SourceValue::Flow { .. }
                )
                || (lower.contains("-mesh/kalshi-")
                    && !is_supplemental_reference_source(&source.source_id)
                    && source.source_id != "kalshi-active-market")
        })
        .map(|source| source.source_id.clone())
        .collect()
}

fn degraded_sources(
    market: &CausalMarketState,
    market_max_age_ns: u64,
    external_max_age_ns: u64,
    reference_max_age_ns: u64,
) -> Vec<String> {
    market
        .sources
        .values()
        .filter(|source| {
            let maximum = if matches!(&source.value, SourceValue::Reference { .. })
                || is_supplemental_reference_source(&source.source_id)
            {
                reference_max_age_ns
            } else if source.family == bot_domain::SourceFamily::Kalshi
                || source.source_id == "kalshi-active-market"
            {
                market_max_age_ns
            } else {
                external_max_age_ns
            };
            let semantically_directional = match &source.value {
                SourceValue::Spot { .. }
                | SourceValue::ExternalBook { .. }
                | SourceValue::ExternalTrade { .. }
                | SourceValue::Route { .. }
                | SourceValue::Reference { .. }
                | SourceValue::KalshiBook { .. } => {
                    is_directional_public_source(&source.source_id)
                        || source.source_id == "kalshi-active-market"
                        || matches!(&source.value, SourceValue::Reference { official: true, .. })
                }
                SourceValue::Heartbeat => {
                    is_intended_directional_source_id(&source.source_id)
                        || is_optional_specialist_source_id(&source.source_id)
                }
                SourceValue::Rpc { .. } | SourceValue::Flow { .. } => {
                    is_optional_specialist_source_id(&source.source_id)
                }
                _ => false,
            };
            semantically_directional
                && (source.status != SourceStatus::Ready
                    || market.now_ns.saturating_sub(source.received_at_ns) > maximum)
        })
        .map(|source| source.source_id.clone())
        .collect()
}

fn median_i64(values: &mut [i64]) -> Option<i64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    Some(values[values.len() / 2])
}

fn median_f64(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|left, right| left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal));
    Some(values[values.len() / 2])
}

fn push_bounded<T>(queue: &mut VecDeque<T>, value: T, maximum: usize) {
    if queue.len() == maximum {
        queue.pop_front();
    }
    queue.push_back(value);
}

#[cfg(test)]
mod tests {
    use super::{ExecutableLegController, LegAction};
    use bot_domain::{
        Asset, CausalMarketState, ExecutableBook, Outcome, PriceMicros, QuantityCenticontracts,
        SourceFamily, SourceSnapshot, SourceStatus, SourceValue, TradeAggressor,
    };

    fn price(raw_cents: i64) -> PriceMicros {
        PriceMicros::from_raw(raw_cents.saturating_mul(10_000))
    }

    fn quantity() -> QuantityCenticontracts {
        QuantityCenticontracts::from_raw(100)
    }

    fn book(yes_bid: i64, yes_ask: i64) -> ExecutableBook {
        let mut book = ExecutableBook::default();
        book.set_bid(Outcome::Yes, price(yes_bid), quantity())
            .unwrap();
        book.set_bid(
            Outcome::No,
            price(100_i64.saturating_sub(yes_ask)),
            quantity(),
        )
        .unwrap();
        book
    }

    fn publish_book(state: &mut CausalMarketState, yes_bid: i64, yes_ask: i64) {
        state.now_ns = state.now_ns.saturating_add(50_000_000);
        let mut book = book(yes_bid, yes_ask);
        book.version = state.kalshi_book.version.saturating_add(1);
        state.publish(SourceSnapshot {
            source_id: "kalshi-active-market".to_owned(),
            asset: state.asset,
            family: SourceFamily::Kalshi,
            source_time_ms: None,
            received_at_ns: state.now_ns,
            version: book.version,
            status: SourceStatus::Ready,
            value: SourceValue::KalshiBook { book },
        });
    }

    fn publish_external_sell(
        controller: &mut ExecutableLegController,
        state: &mut CausalMarketState,
        source_id: &str,
        version: u64,
    ) {
        state.now_ns = state.now_ns.saturating_add(1_000_000);
        let snapshot = SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: state.asset,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: state.now_ns,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::ExternalTrade {
                trade_id: format!("{source_id}:{version}"),
                price: 100_000.0 - version as f64,
                quantity: 1.0,
                aggressor: TradeAggressor::Sell,
            },
        };
        assert!(controller.observe_ordered(state, &snapshot, state.now_ns));
        state.publish(snapshot);
    }

    #[test]
    fn symmetric_executable_paths_enter_both_outcomes_without_a_future_value() {
        for (asset, path, expected) in [
            (Asset::Btc, vec![(73, 75), (74, 76), (76, 78)], Outcome::Yes),
            (Asset::Doge, vec![(23, 25), (22, 24), (20, 22)], Outcome::No),
        ] {
            let mut state = CausalMarketState::empty(asset, 1);
            let mut controller = ExecutableLegController::new(asset);
            let mut action = LegAction::Observe;
            let mut side = None;
            for (bid, ask) in path {
                publish_book(&mut state, bid, ask);
                let decision = controller.evaluate(&state, 1, None, price(1));
                if decision.action == LegAction::Enter {
                    action = decision.action;
                    side = decision.side;
                }
            }
            assert_eq!(action, LegAction::Enter);
            assert_eq!(side, Some(expected));
        }
    }

    #[test]
    fn owned_advancement_is_not_capped_and_supported_reversal_exits() {
        let mut state = CausalMarketState::empty(Asset::Btc, 1);
        let mut controller = ExecutableLegController::new(Asset::Btc);
        let held = Some((Outcome::No, quantity()));
        let mut saw_exit = false;
        let mut last = None;
        for (bid, ask) in [(75, 77), (60, 62), (35, 37), (20, 22), (32, 34), (34, 36)] {
            publish_book(&mut state, bid, ask);
            let decision = controller.evaluate(&state, 1, held, price(1));
            saw_exit |= decision.action == LegAction::Exit;
            last = Some(decision);
        }
        assert!(saw_exit, "last owned transition: {last:#?}");
    }

    #[test]
    fn unchanged_owned_path_requires_independent_provider_families_before_early_exit() {
        let mut state = CausalMarketState::empty(Asset::Btc, 1);
        let mut controller = ExecutableLegController::new(Asset::Btc);
        let held = Some((Outcome::Yes, quantity()));
        publish_book(&mut state, 50, 51);
        assert_eq!(
            controller.evaluate(&state, 1, held, price(1)).action,
            LegAction::Hold
        );

        let coinbase = "btc-mesh/coinbase-btcusd-trades/ws-00";
        for version in 1..=2 {
            publish_external_sell(&mut controller, &mut state, coinbase, version);
        }
        let one_family = controller.evaluate(&state, 1, held, price(1));
        assert_eq!(one_family.action, LegAction::Hold, "{one_family:#?}");
        assert_eq!(
            one_family.metrics.current_liquidation_limit,
            Some(price(50))
        );
        assert_eq!(
            one_family.metrics.post_peak_adverse_provider_family_count,
            1
        );

        let kraken = "btc-mesh/kraken-btcusd-trades/ws-00";
        for version in 1..=2 {
            publish_external_sell(&mut controller, &mut state, kraken, version);
        }
        let independent_reversal = controller.evaluate(&state, 1, held, price(1));
        assert_eq!(
            independent_reversal.action,
            LegAction::Exit,
            "{independent_reversal:#?}"
        );
        assert_eq!(
            independent_reversal.metrics.current_liquidation_limit,
            Some(price(50))
        );
        assert!(
            independent_reversal
                .causes
                .iter()
                .any(|cause| cause == "owned_path:newer_opposite_reversal")
        );
        assert!(
            independent_reversal
                .metrics
                .post_peak_adverse_provider_family_count
                >= 2
        );
    }
}
