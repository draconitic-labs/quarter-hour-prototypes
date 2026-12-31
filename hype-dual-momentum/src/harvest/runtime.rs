//! The launched chain: official HYPE RTI terminal bridge -> one owner ->
//! four-sided fee-aware economics -> event-driven gateway -> cash/lot ledger.
//!
//! Does not construct FeatureEngine, additive TargetController, or instant-fill
//! PaperGateway.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    account::QuadraticFeeModel,
    domain::{ContractSide, OrderAction},
    execution_engine::{
        GatewayClock, SelfTradePrevention, VenueEvent, VenueOrderRequest, VenueTimeInForce,
    },
    order_book::ExecutableMarketState,
    source_catalog,
};

use super::{
    books::{four_paths_present, yes_mid},
    decisions::{DecisionKind, DecisionLog, DecisionTrace},
    detector::{CoordinateSystem, TwoScaleConfig, TwoScaleSignedExcursion},
    discovery::PublishedDiscovery,
    gateway::{GatewayKind, HarvestGateway},
    generation::GenerationScope,
    importer::{self, ImportedEvent},
    ledger::HarvestLedger,
    live::LifecycleUpdate,
    owner::{OwnerCommand, PhysicalSideOwner},
    recon::{apply_bundle, ReconReport},
    sizing::{size_as_hard_cap, size_selected_side, SizeDecision, SizeError},
    terminal::{
        HypeRtiSample, LiveEvidenceGate, TerminalBridge, TerminalBridgeConfig, TerminalEvaluation,
        TerminalView,
    },
};
use crate::execution_engine::kalshi::{
    RsaPssSigner, V2FillRecord, V2OrderSnapshot, V2ReconciliationBundle,
};

#[derive(Debug, Clone)]
pub struct LiveOrderRefresh {
    pub filled: Decimal,
    pub remaining: Decimal,
    pub price: Option<Decimal>,
    pub average_fee: Option<Decimal>,
    pub status: String,
}

/// Constructor evidence for R1 / T1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConstructedChain {
    pub detector: &'static str,
    pub detector_coordinates: &'static str,
    pub owner: &'static str,
    pub economics: &'static str,
    pub gateway: &'static str,
    pub ledger: &'static str,
    pub not_constructed: &'static [&'static str],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RuntimeMode {
    Off,
    Paper,
    Replay,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyMode {
    TerminalBridge,
    LegacyBarrier,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSnapshot {
    pub generation: String,
    pub side: String,
    pub quantity: Decimal,
    pub fee_inclusive_debit: Decimal,
    pub cash: Decimal,
    pub residuals: String,
    pub source_age_ns: u64,
    pub last_decision: String,
    pub mode: String,
    pub on: bool,
    pub allocation: Decimal,
    pub paper: bool,
    pub live: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HarvestConfig {
    pub strategy: StrategyMode,
    pub allocation: Decimal,
    pub balance: Decimal,
    pub coordinate: CoordinateSystem,
    pub parent_barrier: f64,
    pub child_barrier: f64,
    pub rest_base_url: String,
    pub ws_url: String,
    pub key_id_path: Option<PathBuf>,
    pub private_key_path: Option<PathBuf>,
    pub max_429_retries: u32,
    pub record_path: Option<PathBuf>,
    pub terminal: TerminalBridgeConfig,
}

impl Default for HarvestConfig {
    fn default() -> Self {
        Self {
            strategy: StrategyMode::TerminalBridge,
            allocation: Decimal::new(1, 1),
            balance: Decimal::from(100u32),
            coordinate: CoordinateSystem::ExecutableYesMid,
            parent_barrier: 0.04,
            child_barrier: 0.02,
            rest_base_url: super::live::PRODUCTION_REST.into(),
            ws_url: super::live::PRODUCTION_WS.into(),
            key_id_path: None,
            private_key_path: None,
            max_429_retries: 3,
            record_path: Some(PathBuf::from("hype-harvest-events.jsonl")),
            terminal: TerminalBridgeConfig::default(),
        }
    }
}

impl HarvestConfig {
    /// Explicit compatibility mode for historical regression tests only.
    pub fn legacy_barrier() -> Self {
        Self {
            strategy: StrategyMode::LegacyBarrier,
            ..Self::default()
        }
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&text)?;
        config.validate()?;
        if config.strategy == StrategyMode::LegacyBarrier {
            anyhow::bail!(
                "legacy_barrier is test-only and cannot be selected from production config"
            );
        }
        Ok(config)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.allocation <= Decimal::ZERO || self.balance <= Decimal::ZERO {
            anyhow::bail!("allocation and balance must be positive");
        }
        if self.terminal.decision_ttc_seconds <= 0
            || self.terminal.decision_tolerance_seconds < 0
            || self.terminal.separation_threshold <= Decimal::ZERO
            || self.terminal.max_reference_age_ms <= 0
            || self.terminal.max_book_age_ms <= 0
            || self.terminal.direct_min_samples_for_live == 0
        {
            anyhow::bail!("terminal bridge config is invalid");
        }
        Ok(())
    }
}

/// Live IOC leftovers older than this cannot pin later same-side enters.
const SAME_SIDE_STALE_NS: u64 = 2_000_000_000;

/// R3.3: refuse Buys opening risk within this many seconds of window close/roll.
const ENTRY_FREEZE_S: u64 = 90;

#[derive(Debug, Clone)]
struct TrackedOrder {
    order_id: String,
    side: ContractSide,
    action: OrderAction,
    quantity: Decimal,
    filled: Decimal,
    limit: Decimal,
    submitted_ns: u64,
    generation: String,
}

#[derive(Debug, Clone, Copy)]
struct LiveOrderIntent {
    side: ContractSide,
    action: OrderAction,
}

#[derive(Debug, Clone)]
struct LiveFillCoverage {
    order_id: String,
    side: ContractSide,
    action: OrderAction,
    applied_quantity: Decimal,
    unmatched_synthetic_quantity: Decimal,
}

pub struct HarvestRuntime {
    pub constructed: ConstructedChain,
    config: HarvestConfig,
    detector: TwoScaleSignedExcursion,
    terminal: TerminalBridge,
    live_evidence: LiveEvidenceGate,
    owner: PhysicalSideOwner,
    ledger: HarvestLedger,
    gateway: HarvestGateway,
    generation: GenerationScope,
    discovery: Option<PublishedDiscovery>,
    books: Option<ExecutableMarketState>,
    decisions: DecisionLog,
    mode: RuntimeMode,
    kill: bool,
    freeze: bool,
    last_source_ns: u64,
    last_now_ns: u64,
    last_debit: Decimal,
    open_orders: Vec<TrackedOrder>,
    next_client: u64,
    venue_submit_blocked: bool,
    last_venue_status: u16,
    last_venue_reason: String,
    venue_balance: Option<Decimal>,
    book_source: String,
    book_sequence_valid: bool,
    book_received_unix_ms: Option<i64>,
    public_dropped_events: u64,
    recorder_dropped_events: u64,
    live_order_intents: BTreeMap<String, LiveOrderIntent>,
    live_fill_coverage: Vec<LiveFillCoverage>,
    seen_live_fill_ids: BTreeSet<String>,
    /// R3.2 churn brake: last exit's side-terms price and time per (generation, side).
    last_exit: HashMap<(String, ContractSide), (Decimal, u64)>,
    /// R4.1 deferred roll: (successor ticker, grace-start ns) while a predecessor
    /// close is still in flight. The retarget is held until flat or grace expiry.
    roll_pending: Option<(PublishedDiscovery, u64)>,
    /// R4.2: source-ns of the last while-On fills poll (throttled to <= 1/s).
    last_fills_poll_ns: u64,
    /// Tracked-order refresh is bounded independently from the fills page.
    last_order_refresh_ns: u64,
}

impl HarvestRuntime {
    /// Construct the harvest chain.
    ///
    /// Coordinate system (T1): `config.coordinate`, default
    /// `CoordinateSystem::ExecutableYesMid` — executable YES mid-price dollars.
    /// Alternate: `CoordinateSystem::LogitYesProbability`.
    pub fn new(config: HarvestConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let coordinate = config.coordinate;
        // Coordinate for the live detector AND its three Huber jets (1s / 5s / 15s
        // half-lives). Default is executable YES mid dollars — never a mixed
        // HYPE-USD/s + probability/s mixer.
        let detector = TwoScaleSignedExcursion::new(TwoScaleConfig {
            coordinate,
            parent_barrier: config.parent_barrier,
            child_barrier: config.child_barrier,
        });
        let _jets = detector.span_configs();
        let fee_model = default_fee_model();
        let gateway = HarvestGateway::paper(fee_model.clone())?;
        Ok(Self {
            constructed: ConstructedChain {
                detector: match config.strategy {
                    StrategyMode::TerminalBridge => "StrongTerminalBridge(HYPEUSD_RTI vs venue floor strike; 120s, |d|>=0.0015; live tail-gated)",
                    StrategyMode::LegacyBarrier => "TwoScaleSignedExcursion(parent, child, fresh, Huber jets 1s/5s/15s) + stop-flip CUSUM in PhysicalSideOwner::decide; dwell wired into flip urgency; flow-fade dormant until trades feed (LEGACY TEST ONLY)",
                },
                detector_coordinates: match coordinate {
                    CoordinateSystem::ExecutableYesMid => {
                        "executable YES mid (dollars) — written next to HarvestRuntime::new; jets share this series"
                    }
                    CoordinateSystem::LogitYesProbability => {
                        "logit(YES executable mid) — written next to HarvestRuntime::new; jets share this series"
                    }
                },
                owner: "PhysicalSideOwner(enter, hold, exit, failed-turn recovery, rollover; serial close then open)",
                economics: "ExecutableMarketState four-sided curves + QuadraticFeeModel + selected-side sizing",
                gateway: match gateway.kind() {
                    GatewayKind::EventDrivenPaper => "EventDrivenPaperGateway (submit is not a fill)",
                    GatewayKind::KalshiV2 => "KalshiV2Gateway",
                },
                ledger: "HarvestLedger/ExactLedger cash+lots",
                not_constructed: &[
                    "FeatureEngine",
                    "TargetController",
                    "legacy app.rs trading stack",
                    "execution::PaperGateway (instant fill)",
                ],
            },
            detector,
            terminal: TerminalBridge::new(config.terminal.clone()),
            live_evidence: LiveEvidenceGate::default(),
            owner: PhysicalSideOwner::new("unbound"),
            ledger: HarvestLedger::new("unbound", "unbound"),
            gateway,
            generation: GenerationScope::new("unbound"),
            discovery: None,
            books: None,
            decisions: DecisionLog::default(),
            mode: RuntimeMode::Off,
            kill: false,
            freeze: false,
            last_source_ns: 0,
            last_now_ns: 0,
            last_debit: Decimal::ZERO,
            open_orders: Vec::new(),
            next_client: 0,
            venue_submit_blocked: false,
            last_venue_status: 0,
            last_venue_reason: "idle".into(),
            venue_balance: None,
            book_source: "none".into(),
            book_sequence_valid: false,
            book_received_unix_ms: None,
            public_dropped_events: 0,
            recorder_dropped_events: 0,
            live_order_intents: BTreeMap::new(),
            live_fill_coverage: Vec::new(),
            seen_live_fill_ids: BTreeSet::new(),
            last_exit: HashMap::new(),
            roll_pending: None,
            last_fills_poll_ns: 0,
            last_order_refresh_ns: 0,
            config,
        })
    }

    pub fn constructed_chain(&self) -> &ConstructedChain {
        &self.constructed
    }

    pub fn gateway_kind(&self) -> GatewayKind {
        self.gateway.kind()
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let owner = self.owner.snapshot();
        let side = owner
            .side
            .map(|side| format!("{side:?}").to_uppercase())
            .unwrap_or_else(|| "FLAT".into());
        let last = self
            .decisions
            .last()
            .map(DecisionTrace::display)
            .unwrap_or_else(|| "none".into());
        let source_age_ns = wall_ns().saturating_sub(self.last_source_ns);
        RuntimeSnapshot {
            generation: self.generation.generation.clone(),
            side,
            quantity: owner.quantity,
            fee_inclusive_debit: self.last_debit,
            cash: self.ledger.cash(),
            residuals: self.ledger.residuals_display(),
            source_age_ns,
            last_decision: last,
            mode: format!("{:?}", self.mode).to_lowercase(),
            on: self.mode == RuntimeMode::Live,
            allocation: self.config.allocation,
            paper: self.mode == RuntimeMode::Paper,
            live: self.mode == RuntimeMode::Live,
        }
    }

    pub fn trading_enabled(&self) -> bool {
        match self.mode {
            RuntimeMode::Paper | RuntimeMode::Replay => true,
            RuntimeMode::Live => self.gateway.kind() == GatewayKind::KalshiV2,
            RuntimeMode::Off => false,
        }
    }

    /// All recorded decision reasons, oldest first (observability / tests).
    pub fn decision_reasons(&self) -> Vec<String> {
        self.decisions
            .traces()
            .iter()
            .map(|trace| trace.reason.clone())
            .collect()
    }

    pub fn last_decision(&self) -> Option<&DecisionTrace> {
        self.decisions.last()
    }

    /// Completed harvest cycles (R5.1 scorecard / observability).
    pub fn cycles(&self) -> &[super::ledger::HarvestCycle] {
        &self.ledger.cycles
    }

    pub fn account_view(&self) -> AccountView {
        AccountView {
            ticker: self.generation.ticker.clone(),
            generation: self.generation.generation.clone(),
            cash: self.ledger.cash(),
            gross_yes: self.ledger.exact.gross_yes,
            gross_no: self.ledger.exact.gross_no,
            fees: self.ledger.exact.trade_fees,
            cycles: self.ledger.cycles.len(),
        }
    }

    pub fn books(&self) -> Option<&ExecutableMarketState> {
        self.books.as_ref()
    }

    pub fn discovery(&self) -> Option<&PublishedDiscovery> {
        self.discovery.as_ref()
    }

    pub fn detector_coordinates(&self) -> CoordinateSystem {
        self.detector.coordinate_system()
    }

    pub fn strategy_mode(&self) -> StrategyMode {
        self.config.strategy
    }

    pub fn terminal_view(&self) -> TerminalView {
        self.terminal.view()
    }

    pub fn live_evidence_gate(&self) -> &LiveEvidenceGate {
        &self.live_evidence
    }

    pub fn live_strategy_permitted(&self) -> bool {
        self.live_evidence
            .allows_live(self.config.terminal.direct_min_samples_for_live)
    }

    pub fn live_evidence_reason(&self) -> String {
        self.live_evidence
            .reason(self.config.terminal.direct_min_samples_for_live)
    }

    pub fn observe_hype_rti(&mut self, sample: HypeRtiSample) {
        self.terminal.observe_reference(sample);
    }

    pub(crate) fn owner_snapshot(&self) -> super::owner::OwnerSnapshot {
        self.owner.snapshot()
    }

    pub(crate) fn detector_state(&self) -> Option<&super::detector::TwoScaleState> {
        self.detector.state()
    }

    pub(crate) fn generation_bound(&self) -> bool {
        self.generation.ticker != "unbound"
    }

    pub(crate) fn selected_ticker(&self) -> String {
        self.generation.ticker.clone()
    }

    pub(crate) fn ui_orders(&self) -> Vec<super::snapshot::UiOrder> {
        self.open_orders
            .iter()
            .map(|order| super::snapshot::UiOrder {
                id: order.order_id.clone(),
                side: format!("{:?}", order.side).to_uppercase(),
                action: format!("{:?}", order.action).to_uppercase(),
                quantity: order.quantity.to_string(),
                limit: order.limit.to_string(),
            })
            .collect()
    }

    pub(crate) fn ui_events(&self) -> Vec<String> {
        self.decisions
            .traces()
            .iter()
            .rev()
            .take(24)
            .map(|trace| trace.display())
            .collect()
    }

    pub fn start_paper(&mut self) -> anyhow::Result<()> {
        if self.mode == RuntimeMode::Live || self.gateway.kind() == GatewayKind::KalshiV2 {
            anyhow::bail!("paper start refused while live gateway/order truth may exist; flatten and turn Off first");
        }
        self.gateway = HarvestGateway::paper(self.fee_model())?;
        self.mode = RuntimeMode::Paper;
        self.kill = false;
        self.record(DecisionKind::Flat, "paper start", 0);
        Ok(())
    }

    pub fn stop_paper(&mut self) {
        self.mode = RuntimeMode::Off;
        self.record(DecisionKind::Flat, "paper stop", 0);
    }

    pub async fn start_replay(&mut self, path: &Path) -> anyhow::Result<()> {
        self.start_paper()?;
        self.mode = RuntimeMode::Replay;
        self.ingest_recording(path).await?;
        Ok(())
    }

    pub fn stop_replay(&mut self) {
        self.mode = RuntimeMode::Off;
        self.record(DecisionKind::Flat, "replay stop", 0);
    }

    /// On. First-class live control. No second software lock.
    pub fn turn_on(&mut self) -> anyhow::Result<()> {
        if self.config.strategy == StrategyMode::TerminalBridge && !self.live_strategy_permitted() {
            let reason = self
                .live_evidence
                .reason(self.config.terminal.direct_min_samples_for_live);
            self.record(
                DecisionKind::Refuse,
                &format!("live terminal entry refused: {reason}"),
                0,
            );
            anyhow::bail!(reason);
        }
        // R2.3: clear only the stop-flip CUSUM coords; do not inherit stale state.
        self.owner.clear_stop_flip_state();
        self.clear_venue_block();
        self.last_venue_reason = "unproven".into();
        self.venue_balance = None;
        match load_live_credentials(&self.config) {
            Ok((key_id, pem)) => {
                self.gateway = HarvestGateway::live(&self.config.rest_base_url, &key_id, &pem)?;
            }
            Err(error) => {
                self.record(
                    DecisionKind::Refuse,
                    &format!("live V2 client selected; credentials unavailable ({error})"),
                    0,
                );
                // Still mark live: On is authorization. Missing creds are a
                // refuse reason, not a second unlock.
                self.mode = RuntimeMode::Live;
                self.constructed.gateway = "KalshiV2Gateway";
                return Ok(());
            }
        }
        self.mode = RuntimeMode::Live;
        self.kill = false;
        self.constructed.gateway = "KalshiV2Gateway";
        self.record(
            DecisionKind::Flat,
            "On: live trading at current allocation",
            0,
        );
        Ok(())
    }

    pub fn turn_off(&mut self) {
        self.mode = RuntimeMode::Off;
        self.venue_submit_blocked = false;
        if self.last_venue_reason == "unproven" {
            self.last_venue_reason = "idle".into();
        }
        self.record(DecisionKind::Flat, "Off", 0);
    }

    pub async fn flatten_live_then_off(&mut self) {
        let _ = self.cancel_open_orders().await;
        let current = self.generation.ticker.clone();
        let predecessor = self.generation.predecessor.clone();
        // Recon the window we actually traded first. If discovery already
        // rolled, apply that ticker, then reset onto the live generation so
        // predecessor lots do not stick to the next market.
        if let Some(previous) =
            predecessor.filter(|previous| previous != "unbound" && previous != &current)
        {
            self.reconcile_named_recording(&previous, wall_ns()).await;
            self.reset_ledger_for_generation(&current, &current, wall_ns());
            self.owner.reset_generation(&current);
        }
        if current != "unbound" {
            self.reconcile_named_recording(&current, wall_ns()).await;
        }
        self.turn_off();
    }

    pub fn set_book_source(&mut self, source: impl Into<String>) {
        self.book_source = source.into();
        self.book_sequence_valid = self.book_source == "ws-sequence-valid";
    }

    pub fn invalidate_sequence_book(&mut self, reason: &str) {
        self.book_sequence_valid = false;
        self.book_source = "ws-invalid".into();
        self.record(
            DecisionKind::Refuse,
            &format!("sequence book invalidated: {reason}"),
            wall_ns(),
        );
    }

    pub fn book_source(&self) -> &str {
        &self.book_source
    }

    pub fn book_sequence_valid(&self) -> bool {
        self.book_sequence_valid
    }

    pub fn public_dropped_events(&self) -> u64 {
        self.public_dropped_events
    }

    pub fn recorder_dropped_events(&self) -> u64 {
        self.recorder_dropped_events
    }

    pub fn note_recorder_drop(&mut self) {
        self.recorder_dropped_events = self.recorder_dropped_events.saturating_add(1);
        self.record(
            DecisionKind::Refuse,
            "append-only recorder queue dropped a required public event",
            wall_ns(),
        );
    }

    pub(crate) fn public_ws_signer(&self) -> Option<RsaPssSigner> {
        let (key_id, pem) = load_live_credentials(&self.config).ok()?;
        RsaPssSigner::from_pkcs8_pem(key_id, &pem).ok()
    }

    pub fn note_public_drops(&mut self, count: u64) {
        self.public_dropped_events = self.public_dropped_events.saturating_add(count);
        self.book_sequence_valid = false;
        self.record(
            DecisionKind::Refuse,
            &format!(
                "public ordered-event queue dropped {count}; book invalid until snapshot recovery"
            ),
            wall_ns(),
        );
    }

    pub async fn apply_hype_rti(&mut self, sample: HypeRtiSample) -> anyhow::Result<()> {
        self.apply_hype_rti_at(sample, wall_ns()).await
    }

    async fn apply_hype_rti_at(
        &mut self,
        sample: HypeRtiSample,
        now_ns: u64,
    ) -> anyhow::Result<()> {
        self.terminal.observe_reference(sample);
        if self.trading_enabled() && self.books.is_some() {
            self.decide_and_act(now_ns).await?;
        } else if self.config.strategy == StrategyMode::TerminalBridge && self.books.is_some() {
            self.shadow_terminal(now_ns);
        }
        Ok(())
    }

    pub async fn apply_lifecycle(&mut self, update: LifecycleUpdate) -> anyhow::Result<()> {
        if update.market_ticker != self.generation.ticker {
            self.record(
                DecisionKind::Refuse,
                &format!(
                    "ignore lifecycle for non-active ticker {}",
                    update.market_ticker
                ),
                wall_ns(),
            );
            return Ok(());
        }
        if let Some(strike) = update.floor_strike {
            if let Some(discovery) = self.discovery.as_mut() {
                discovery.floor_strike = Some(strike);
            }
        }
        if update.event_type == "determined" {
            let outcome = match update.result.as_deref() {
                Some("yes") => ContractSide::Yes,
                Some("no") => ContractSide::No,
                other => anyhow::bail!("determination missing yes/no result: {other:?}"),
            };
            let now_ns = update
                .source_unix_ms
                .map(|ms| ms.max(0) as u64 * 1_000_000)
                .unwrap_or_else(wall_ns);
            if matches!(self.mode, RuntimeMode::Paper | RuntimeMode::Replay) {
                let payout = self.ledger.settle(outcome);
                self.owner.apply_inventory(Decimal::ZERO, Decimal::ZERO);
                let net = self
                    .ledger
                    .cycles
                    .last()
                    .map(|cycle| cycle.cash)
                    .unwrap_or(Decimal::ZERO);
                self.terminal.mark_settled(format!(
                    "paper determined {outcome:?}; payout={payout}, last-cycle net={net}"
                ));
                self.record(
                    DecisionKind::Exit,
                    &format!("paper settlement {outcome:?}: payout={payout}, last-cycle net={net}"),
                    now_ns,
                );
            } else if self.mode == RuntimeMode::Live {
                let ticker = self.generation.ticker.clone();
                self.reconcile_named_recording(&ticker, now_ns).await;
                self.terminal
                    .mark_settled(format!("venue determined {outcome:?}; reconciled"));
            } else {
                self.terminal
                    .mark_settled(format!("observed venue determination {outcome:?}"));
            }
            self.maybe_complete_roll(now_ns).await;
        }
        Ok(())
    }

    pub async fn heartbeat(&mut self, now_ns: u64) -> anyhow::Result<()> {
        if self.trading_enabled() && self.books.is_some() {
            self.decide_and_act(now_ns).await?;
        } else if self.config.strategy == StrategyMode::TerminalBridge && self.books.is_some() {
            self.shadow_terminal(now_ns);
        }
        Ok(())
    }

    pub fn venue_submits_blocked(&self) -> bool {
        self.venue_submit_blocked
    }

    pub fn last_venue_reason(&self) -> &str {
        &self.last_venue_reason
    }

    pub fn last_venue_status(&self) -> u16 {
        self.last_venue_status
    }

    pub fn venue_balance(&self) -> Option<Decimal> {
        self.venue_balance
    }

    pub fn venue_submit_label(&self) -> String {
        if self.mode != RuntimeMode::Live {
            return "IDLE".into();
        }
        if self.venue_submit_blocked {
            return format!("BLOCKED_{}", self.last_venue_status);
        }
        if self.last_venue_reason == "accepted" {
            return "OK".into();
        }
        if self.last_venue_reason == "unproven" || self.last_venue_status == 0 {
            return "UNPROVEN".into();
        }
        format!("LAST_{}", self.last_venue_status)
    }

    pub fn note_venue_failure(&mut self, status: u16, reason: impl Into<String>) {
        self.last_venue_status = status;
        self.last_venue_reason = reason.into();
        if matches!(status, 401 | 403 | 404 | 410) {
            self.venue_submit_blocked = true;
        }
    }

    fn clear_venue_block(&mut self) {
        self.venue_submit_blocked = false;
        self.last_venue_status = 0;
        self.last_venue_reason = "unproven".into();
    }

    pub async fn refresh_live_account(&mut self) -> anyhow::Result<Option<Decimal>> {
        if self.mode != RuntimeMode::Live || self.gateway.kind() != GatewayKind::KalshiV2 {
            return Ok(self.venue_balance);
        }
        let timestamp_ms = chrono::Utc::now().timestamp_millis().to_string();
        match self.gateway.get_balance(timestamp_ms).await {
            Ok(Some(balance)) => {
                self.venue_balance = Some(balance);
                self.config.balance = balance;
                Ok(Some(balance))
            }
            Ok(None) => Ok(self.venue_balance),
            Err(error) => {
                self.record(
                    DecisionKind::Refuse,
                    &format!("venue balance fetch failed: {error}"),
                    wall_ns(),
                );
                Err(anyhow::anyhow!(error))
            }
        }
    }

    pub async fn kill(&mut self) -> OwnerCommand {
        self.kill = true;
        let command = self
            .owner
            .decide(None, true, self.freeze, None, Decimal::ZERO);
        self.apply_command(command.clone(), self.last_source_ns)
            .await;
        command
    }

    pub fn freeze(&mut self) {
        self.freeze = true;
        self.record(
            DecisionKind::Hold,
            "freeze: retain ownership of old orders",
            0,
        );
    }

    pub fn set_allocation(&mut self, allocation: Decimal) {
        self.config.allocation = allocation;
    }

    pub fn set_balance(&mut self, balance: Decimal) {
        self.config.balance = balance;
    }

    pub async fn ingest_recording(&mut self, path: &Path) -> anyhow::Result<()> {
        let events = importer::import_path(path).map_err(anyhow::Error::msg)?;
        self.ingest_imported(events).await
    }

    pub async fn ingest_imported(&mut self, events: Vec<ImportedEvent>) -> anyhow::Result<()> {
        for event in events {
            match event {
                ImportedEvent::Window {
                    discovery,
                    source_ns,
                    ..
                } => {
                    self.apply_discovery(discovery, source_ns).await?;
                }
                ImportedEvent::Book {
                    ticker,
                    source_ns,
                    market,
                } => {
                    self.set_book_source("ws-sequence-valid");
                    self.apply_book(ticker, market, source_ns).await?;
                }
                ImportedEvent::Reference(sample) => {
                    let source_ns =
                        (sample.received_unix_ms.max(0) as u64).saturating_mul(1_000_000);
                    self.apply_hype_rti_at(sample, source_ns).await?
                }
                ImportedEvent::Lifecycle(update) => self.apply_lifecycle(update).await?,
            }
        }
        Ok(())
    }

    pub async fn apply_discovery(
        &mut self,
        discovery: PublishedDiscovery,
        source_ns: u64,
    ) -> anyhow::Result<()> {
        if discovery.series_ticker != source_catalog::expected_series_ticker() {
            anyhow::bail!("discovery series is not KXHYPE15M");
        }
        let ticker = discovery.market_ticker.clone();
        // R4.1: finish any deferred roll first (predecessor now flat or grace up).
        self.maybe_complete_roll(source_ns).await;
        let is_new = self.generation.ticker != "unbound" && ticker != self.generation.ticker;
        if is_new && self.owner.snapshot().quantity > Decimal::ZERO {
            if self.config.strategy == StrategyMode::TerminalBridge {
                // The measured intervention owns its lot through venue
                // determination. Remember the successor, but never convert a
                // settlement hold into the legacy five-second swing exit.
                self.roll_pending = Some((discovery, source_ns));
                self.record(
                    DecisionKind::Hold,
                    "terminal lot holds through determination; successor roll deferred",
                    source_ns,
                );
                self.last_source_ns = source_ns;
                return Ok(());
            }
            // R4.1: a successor is discovered while we
            // still HOLD the predecessor. Do NOT retarget: that would route the
            // close (and any sizing) onto the successor's ticker/book. Instead
            // close the predecessor on the CURRENT ticker against the current
            // book, remember the successor, and complete the roll when inventory
            // reaches zero or after a 5s grace. books/ledger/detector are left
            // intact until then; the successor discovery is not stored yet.
            if self
                .roll_pending
                .as_ref()
                .map(|(next, _)| next.market_ticker != ticker)
                .unwrap_or(true)
            {
                self.roll_pending = Some((discovery, source_ns));
            }
            let _ = self.cancel_open_orders().await;
            let command = self.owner.begin_rollover(&ticker);
            self.apply_command(command, source_ns).await;
            self.last_source_ns = source_ns;
            return Ok(());
        }
        if is_new {
            // Flat: safe to retarget and scope a fresh generation now.
            self.live_order_intents.clear();
            self.live_fill_coverage.clear();
            self.seen_live_fill_ids.clear();
            let _ = self.cancel_open_orders().await;
            self.generation.retarget(&ticker);
            let command = self.owner.begin_rollover(&ticker);
            self.apply_command(command, source_ns).await;
            self.detector.reset();
            self.terminal.reset_generation(&ticker);
            self.reset_ledger_for_generation(&ticker, &ticker, source_ns);
            self.books = None;
            self.book_sequence_valid = false;
            self.book_received_unix_ms = None;
            self.open_orders
                .retain(|order| order.generation == self.generation.generation);
        } else if self.generation.ticker == "unbound" {
            self.generation = GenerationScope::new(&ticker);
            self.owner.reset_generation(&ticker);
            self.ledger = HarvestLedger::new(&ticker, &ticker);
            self.terminal.reset_generation(&ticker);
        }
        if self.books.is_none() {
            if let (Some(yb), Some(ya)) = (discovery.yes_bid, discovery.yes_ask) {
                if let Ok(market) = super::books::book_from_yes_top(
                    &ticker,
                    yb,
                    Decimal::ONE,
                    ya,
                    Decimal::ONE,
                    self.quantity_increment(),
                    format!("discovery-top:{ticker}"),
                    source_ns,
                ) {
                    self.books = Some(market);
                    if let Some(mid) = yes_mid(self.books.as_ref().unwrap()) {
                        self.detector.observe_yes_mid(mid, source_ns);
                    }
                }
            }
        }
        self.discovery = Some(discovery);
        self.last_source_ns = source_ns;
        Ok(())
    }

    pub async fn apply_book(
        &mut self,
        ticker: String,
        market: ExecutableMarketState,
        source_ns: u64,
    ) -> anyhow::Result<()> {
        // R4.1: a pending roll may complete on this tick (predecessor flat, or
        // grace expired), retargeting the generation before the active check.
        self.maybe_complete_roll(source_ns).await;
        if self.generation.ticker != "unbound" && !self.generation.is_active(&ticker) {
            self.record(
                DecisionKind::Refuse,
                &format!("ignore predecessor ticker {ticker}"),
                source_ns,
            );
            return Ok(());
        }
        if self.generation.ticker == "unbound" {
            self.generation = GenerationScope::new(&ticker);
            self.owner.reset_generation(&ticker);
            self.ledger = HarvestLedger::new(&ticker, &ticker);
        }
        if !four_paths_present(&market) {
            anyhow::bail!("book is missing a four-sided curve");
        }
        if matches!(self.mode, RuntimeMode::Paper | RuntimeMode::Replay) {
            self.match_paper_orders(&market, source_ns).await?;
        }
        if self.mode == RuntimeMode::Live && self.gateway.kind() == GatewayKind::KalshiV2 {
            // WHILE_ON: poll fills + GET-order on tracked remainders. Fail-open.
            // R4.2 (N2): the fills poll runs at most once per second, not once per
            // book event (which multiplied REST QPS under a fast book cadence).
            if self.last_fills_poll_ns == 0
                || source_ns.saturating_sub(self.last_fills_poll_ns) >= 1_000_000_000
            {
                self.last_fills_poll_ns = source_ns;
                let _ = self.refresh_live_fills().await;
            }
            if self.last_order_refresh_ns == 0
                || source_ns.saturating_sub(self.last_order_refresh_ns) >= 1_000_000_000
            {
                self.last_order_refresh_ns = source_ns;
                let _ = self.refresh_tracked_live_orders().await;
            }
        }
        if let Some(mid) = yes_mid(&market) {
            self.detector.observe_yes_mid(mid, source_ns);
        }
        self.books = Some(market);
        self.book_received_unix_ms = Some((source_ns / 1_000_000) as i64);
        self.last_source_ns = source_ns;
        self.last_now_ns = wall_ns();
        if self.trading_enabled() {
            self.decide_and_act(source_ns).await?;
        } else if self.config.strategy == StrategyMode::TerminalBridge {
            self.shadow_terminal(source_ns);
        } else {
            self.record(
                DecisionKind::Flat,
                "observing; trading remains Off until On or paper",
                source_ns,
            );
        }
        Ok(())
    }

    pub async fn decide_and_act(&mut self, now_ns: u64) -> anyhow::Result<()> {
        self.last_now_ns = now_ns;
        if self.config.strategy == StrategyMode::TerminalBridge {
            return self.decide_terminal(now_ns).await;
        }
        let capability = if self.books.is_none() {
            Some("unsynchronized book")
        } else if self.discovery.is_none() && self.generation.ticker == "unbound" {
            Some("unknown market identity")
        } else {
            None
        };
        // R3.4: no Decimal::ONE default. No book => no calibrated quantity => 0;
        // capability_missing already routes decide to exit/hold in that case.
        let qty = self.calibrated_quantity().unwrap_or(Decimal::ZERO);
        let command = self.owner.decide(
            self.detector.state(),
            self.kill,
            self.freeze,
            capability,
            qty,
        );
        if command.reason.starts_with("stop-flip") || command.reason.contains("span-race turn") {
            self.detector.reset_leg_peaks();
        }
        self.apply_command(command, now_ns).await;
        Ok(())
    }

    async fn decide_terminal(&mut self, now_ns: u64) -> anyhow::Result<()> {
        if self.kill {
            let command = self
                .owner
                .decide(None, true, self.freeze, None, Decimal::ZERO);
            self.apply_command(command, now_ns).await;
            return Ok(());
        }
        if self.freeze {
            self.record(
                DecisionKind::Hold,
                "terminal bridge frozen; no new entry",
                now_ns,
            );
            return Ok(());
        }
        let Some(discovery) = self.discovery.as_ref() else {
            self.record(
                DecisionKind::Refuse,
                "terminal bridge missing exact discovery",
                now_ns,
            );
            return Ok(());
        };
        let now_ms = (now_ns / 1_000_000) as i64;
        let evaluation = self.terminal.evaluate(
            now_ms,
            discovery.close_time.timestamp_millis(),
            discovery.floor_strike,
            self.book_received_unix_ms,
            self.book_sequence_valid,
        );
        match evaluation {
            TerminalEvaluation::Wait(reason) => {
                self.record(
                    DecisionKind::Hold,
                    &format!("terminal bridge: {reason}"),
                    now_ns,
                );
            }
            TerminalEvaluation::Refuse(reason) => {
                self.record(
                    DecisionKind::Refuse,
                    &format!("terminal bridge: {reason}"),
                    now_ns,
                );
            }
            TerminalEvaluation::Signal(signal) => {
                if self.mode == RuntimeMode::Live && !self.live_strategy_permitted() {
                    let reason = self
                        .live_evidence
                        .reason(self.config.terminal.direct_min_samples_for_live);
                    self.record(
                        DecisionKind::Refuse,
                        &format!("terminal bridge live gate: {reason}"),
                        now_ns,
                    );
                    self.terminal.mark_attempted();
                    return Ok(());
                }
                let owner = self.owner.snapshot();
                if owner.quantity > Decimal::ZERO || !self.open_orders.is_empty() {
                    self.record(
                        DecisionKind::Refuse,
                        "terminal bridge requires flat inventory and no working orders",
                        now_ns,
                    );
                    self.terminal.mark_attempted();
                    return Ok(());
                }
                let path = match signal.side {
                    ContractSide::Yes => crate::order_book::ExecutablePath::YesBuy,
                    ContractSide::No => crate::order_book::ExecutablePath::NoBuy,
                };
                let top_depth = self
                    .books
                    .as_ref()
                    .and_then(|market| market.curve(path).levels.first())
                    .map(|level| level.available_quantity)
                    .unwrap_or(Decimal::ZERO);
                if top_depth < Decimal::ONE {
                    self.record(
                        DecisionKind::Refuse,
                        &format!(
                            "terminal decision-book top depth {top_depth} < one contract; no walk or downsize"
                        ),
                        now_ns,
                    );
                    self.terminal.mark_attempted();
                    return Ok(());
                }
                // The validated cell is one displayed contract. Depth walks or
                // fractional scaling are different interventions and require
                // their own evidence.
                let quantity = Decimal::ONE;
                let command = OwnerCommand {
                    kind: DecisionKind::Enter,
                    side: Some(signal.side),
                    target_quantity: quantity,
                    serial_close_then_open: false,
                    reason: format!(
                        "terminal bridge IOC {:?}: d={} RTI={} strike={} TTC={}ms",
                        signal.side, signal.separation, signal.rti, signal.strike, signal.ttc_ms
                    ),
                };
                // Persist the one-shot latch before the asynchronous submit.
                self.terminal.mark_attempted();
                self.apply_command(command, now_ns).await;
            }
        }
        Ok(())
    }

    fn shadow_terminal(&mut self, now_ns: u64) {
        let Some(discovery) = self.discovery.as_ref() else {
            return;
        };
        let mut shadow = self.terminal.clone();
        let outcome = shadow.evaluate(
            (now_ns / 1_000_000) as i64,
            discovery.close_time.timestamp_millis(),
            discovery.floor_strike,
            self.book_received_unix_ms,
            self.book_sequence_valid,
        );
        let reason = match outcome {
            TerminalEvaluation::Wait(reason) => reason,
            TerminalEvaluation::Signal(signal) => format!(
                "SHADOW QUALIFIED {:?}: d={} RTI={} strike={}",
                signal.side, signal.separation, signal.rti, signal.strike
            ),
            TerminalEvaluation::Refuse(reason) => format!("SHADOW REFUSED: {reason}"),
        };
        self.record(
            DecisionKind::Hold,
            &format!("terminal shadow: {reason}"),
            now_ns,
        );
    }

    /// Optional Kalshi aggressive trade. No tape this step is silence, not 0.
    pub fn observe_aggressive_trade(&mut self, yes_price: f64, signed_qty: f64) {
        self.detector
            .observe_aggressive_trade(yes_price, signed_qty);
    }

    pub async fn apply_command(&mut self, command: OwnerCommand, now_ns: u64) {
        self.record(command.kind, &command.reason, now_ns);
        if matches!(command.kind, DecisionKind::Enter | DecisionKind::Exit)
            && self.mode == RuntimeMode::Live
            && self.venue_submit_blocked
        {
            self.record(
                DecisionKind::Refuse,
                &format!(
                    "expression refused: venue path blocked after HTTP {} ({}); not retrying the same dead URL",
                    self.last_venue_status, self.last_venue_reason
                ),
                now_ns,
            );
            return;
        }
        if !self.trading_enabled() {
            return;
        }
        if self.mode == RuntimeMode::Live && self.gateway.kind() != GatewayKind::KalshiV2 {
            self.record(
                DecisionKind::Refuse,
                "live On is armed but V2 client is not constructed; not submitting paper as live",
                now_ns,
            );
            return;
        }
        if matches!(command.kind, DecisionKind::Enter | DecisionKind::Exit) {
            if let Err(error) = self.express(command, now_ns).await {
                self.record(
                    DecisionKind::Refuse,
                    &format!("expression refused: {error}"),
                    now_ns,
                );
            }
        }
    }

    pub async fn reconcile_selected(&mut self) -> anyhow::Result<String> {
        let ticker = self.generation.ticker.clone();
        if ticker == "unbound" {
            anyhow::bail!("no selected ticker to reconcile");
        }
        self.reconcile_named(&ticker).await
    }

    pub async fn reconcile_named(&mut self, ticker: &str) -> anyhow::Result<String> {
        if ticker == "unbound" || ticker.is_empty() {
            anyhow::bail!("no selected ticker to reconcile");
        }
        let timestamp_ms = chrono::Utc::now().timestamp_millis().to_string();
        match self.gateway.reconcile_ticker(ticker, timestamp_ms).await? {
            None => Ok("paper/replay has no venue recon; account truth stays fill-driven".into()),
            Some(bundle) => {
                let report =
                    apply_bundle(ticker, &bundle, &mut self.ledger).map_err(anyhow::Error::msg)?;
                self.owner
                    .apply_inventory(self.ledger.exact.gross_yes, self.ledger.exact.gross_no);
                self.record(
                    DecisionKind::Hold,
                    &format!(
                        "reconciled {ticker}: official net {} cash invented={}",
                        report.official_net,
                        report.cash_invented()
                    ),
                    wall_ns(),
                );
                Ok(format!(
                    "reconciled {ticker} net={} pages={}",
                    report.official_net, report.pages
                ))
            }
        }
    }

    /// R1.4: never zero the ledger while inventory is open (tape 02:00:19Z:
    /// cash -4.35 -> 0 with 0.10 YES still held). Refuse the reset and converge
    /// to the venue via recon instead; the reset only proceeds when flat. R4.1
    /// makes reset-while-holding rare, but the invariant is enforced here too.
    fn reset_ledger_for_generation(&mut self, ticker: &str, generation: &str, now_ns: u64) {
        let held = self.owner.snapshot().quantity;
        if held > Decimal::ZERO {
            self.record(
                DecisionKind::Refuse,
                &format!("ledger reset refused: {held} lots open; converge via recon, not zeroing"),
                now_ns,
            );
            return;
        }
        debug_assert!(
            self.owner.snapshot().quantity.is_zero(),
            "R1.4 invariant: ledger reset only when flat"
        );
        self.ledger.reset_generation(ticker, generation);
    }

    /// R4.1: complete a deferred roll once the predecessor close has filled to
    /// flat, or after a 5s grace the close could not execute. Recons the
    /// predecessor (recording the outcome), then retargets and
    /// resets owner + ledger + detector in the same step.
    async fn maybe_complete_roll(&mut self, now_ns: u64) {
        let Some((successor, grace_start)) = self.roll_pending.clone() else {
            return;
        };
        let flat = self.owner.snapshot().quantity.is_zero();
        if self.config.strategy == StrategyMode::TerminalBridge && !flat {
            // Terminal identity is hold-to-determination. The legacy swing
            // grace is never authority to retarget an unsettled terminal lot.
            return;
        }
        let grace_expired = now_ns.saturating_sub(grace_start) >= 5_000_000_000;
        if !(flat || grace_expired) {
            return;
        }
        // Grace expired while still holding => the close could not execute
        // (no depth / rejected). This is the flatten_live_then_off-equivalent
        // path: recon the predecessor and, live, end Off for safety.
        let grace_off = grace_expired && !flat && self.mode == RuntimeMode::Live;
        let predecessor = self.generation.ticker.clone();
        self.reconcile_named_recording(&predecessor, now_ns).await;
        self.live_order_intents.clear();
        self.live_fill_coverage.clear();
        self.seen_live_fill_ids.clear();
        let _ = self.cancel_open_orders().await;
        let successor_ticker = successor.market_ticker.clone();
        self.generation.retarget(&successor_ticker);
        self.detector.reset();
        self.terminal.reset_generation(&successor_ticker);
        self.owner.reset_generation(&successor_ticker);
        self.reset_ledger_for_generation(&successor_ticker, &successor_ticker, now_ns);
        self.discovery = Some(successor);
        self.books = None;
        self.book_sequence_valid = false;
        self.book_received_unix_ms = None;
        self.open_orders
            .retain(|order| order.generation == self.generation.generation);
        self.roll_pending = None;
        if grace_off {
            self.turn_off();
        }
    }

    /// Reconcile a ticker and ALWAYS record the outcome -- a
    /// "reconciled {ticker}" line on success (venue or paper/replay) or an
    /// explicit Refuse naming the recon failure. Never swallow the result.
    async fn reconcile_named_recording(&mut self, ticker: &str, now_ns: u64) {
        match self.reconcile_named(ticker).await {
            Ok(message) => {
                // reconcile_named records "reconciled {ticker}: official net ..."
                // only on a venue bundle. For paper/replay (no venue recon) record
                // the fill-driven outcome so every reconciled ticker has a line.
                if message.starts_with("paper/replay") {
                    self.record(
                        DecisionKind::Hold,
                        &format!("reconciled {ticker}: {message}"),
                        now_ns,
                    );
                }
            }
            Err(error) => {
                self.record(
                    DecisionKind::Refuse,
                    &format!("reconcile refused for {ticker}: {error}"),
                    now_ns,
                );
            }
        }
    }

    async fn cancel_open_orders(&mut self) -> anyhow::Result<()> {
        let orders = self.open_orders.clone();
        let clock = GatewayClock {
            monotonic_ns: wall_ns(),
            unix_time_ms: chrono::Utc::now().timestamp_millis(),
        };
        let mut still_open = Vec::new();
        for order in orders {
            match self.gateway.cancel(&order.order_id, clock).await {
                Ok(()) => {
                    self.record(
                        DecisionKind::Exit,
                        &format!("canceled leftover {:?} {}", order.side, order.order_id),
                        wall_ns(),
                    );
                }
                Err(error) if error.venue_status() == Some(404) => {}
                Err(error) => {
                    self.record(
                        DecisionKind::Refuse,
                        &format!("cancel {} failed: {error}", order.order_id),
                        wall_ns(),
                    );
                    still_open.push(order);
                    continue;
                }
            }
        }
        self.open_orders = still_open;
        Ok(())
    }

    async fn express(&mut self, command: OwnerCommand, now_ns: u64) -> anyhow::Result<()> {
        if command.kind == DecisionKind::Enter && !self.open_orders.is_empty() {
            if self.mode == RuntimeMode::Live {
                let _ = self.refresh_live_order_list().await;
            }
            self.drop_filled_or_stale_orders(now_ns);
            let same_side = command.side.is_some_and(|side| {
                self.open_orders.iter().any(|order| {
                    order.side == side
                        && order.quantity > Decimal::ZERO
                        && !self.order_is_stale(order, now_ns)
                })
            });
            if same_side {
                // Fresh remainder only. remaining==0 / stale / GET-order drop
                // already ran — a leftover cannot pin the whole window.
                return Ok(());
            }
            if !self.open_orders.is_empty() {
                self.cancel_open_orders().await?;
            }
        }
        if command.kind == DecisionKind::Exit && !self.open_orders.is_empty() {
            self.cancel_open_orders().await?;
        }
        let Some(market) = self.books.clone() else {
            anyhow::bail!("no book");
        };
        let side = command.side.ok_or_else(|| anyhow::anyhow!("no side"))?;
        if command.serial_close_then_open && command.kind == DecisionKind::Exit {
            // Close only. Open waits for inventory to reach zero.
        }
        let action = if command.kind == DecisionKind::Exit {
            OrderAction::Sell
        } else {
            OrderAction::Buy
        };
        let quantity = if action == OrderAction::Sell {
            let held = self.owner.snapshot().quantity;
            if held <= Decimal::ZERO {
                anyhow::bail!("exit with no held quantity");
            }
            held
        } else {
            // R3.4: no Decimal::ONE floor. The owner-decided target flows through
            // target_for_buy below (weak evidence changes size, not existence).
            command.target_quantity
        };
        let target_for_buy =
            if action == OrderAction::Buy && command.target_quantity > Decimal::ZERO {
                Some(command.target_quantity)
            } else {
                None
            };
        let sized = size_selected_side(
            side,
            action,
            if action == OrderAction::Buy {
                self.config.allocation
            } else {
                quantity
            },
            self.quantity_increment(),
            self.venue_balance.unwrap_or(self.config.balance),
            &market,
            &self.fee_model(),
            side,
            target_for_buy,
        );
        let sized = match sized {
            Ok(sized) => sized,
            Err(SizeError::CapSemanticsZero) => {
                anyhow::bail!("cap-semantics produced quantity 0");
            }
            Err(error) => anyhow::bail!(error),
        };
        // R3.3 (N6): end-of-window entry freeze. Refuse Buys when the parsed
        // venue close_time is within ENTRY_FREEZE_S of now. Sells, cancels, and
        // kill are always allowed (they are the Exit path, not this Buy branch).
        if action == OrderAction::Buy {
            if let Some(discovery) = self.discovery.as_ref() {
                let now_ms = (now_ns / 1_000_000) as i64;
                let remaining_ms = discovery.close_time.timestamp_millis() - now_ms;
                if remaining_ms < (ENTRY_FREEZE_S * 1000) as i64 {
                    self.record(
                        DecisionKind::Refuse,
                        &format!(
                            "entry freeze: {}s to close < ENTRY_FREEZE_S={ENTRY_FREEZE_S}s; no new risk before roll",
                            remaining_ms / 1000
                        ),
                        now_ns,
                    );
                    return Ok(());
                }
            }
        }
        // R3.2: minimum-edge gate on every Buy (entries and flip-opens
        // alike). Refuse a buy whose best-case payout cannot beat the round-trip
        // cost, or a churn re-entry within 10s that has not improved by cost_rt.
        // A Refuse does not force Flat and does not veto sign; the next decide
        // re-evaluates. R3.1: the owner latch was already consumed by decide, so
        // refusing here does not fall through to align(parent.sign) this tick.
        if action == OrderAction::Buy {
            if self.config.strategy == StrategyMode::TerminalBridge {
                // The terminal intervention is a one-way hold to $1/0
                // determination, not a round trip. Its maximum winning payout
                // must exceed the exact fee-inclusive entry debit.
                let payout = sized.quantity;
                if sized.fee_inclusive_debit >= payout {
                    self.record(
                        DecisionKind::Refuse,
                        &format!(
                            "terminal payout refuse: fee-inclusive debit {} >= winning payout {}",
                            sized.fee_inclusive_debit, payout
                        ),
                        now_ns,
                    );
                    return Ok(());
                }
            } else if let Some(reason) = self.entry_edge_refusal(&market, side, &sized, now_ns) {
                self.record(DecisionKind::Refuse, &reason, now_ns);
                return Ok(());
            }
        }
        self.last_debit = sized.fee_inclusive_debit;
        let clock = GatewayClock {
            monotonic_ns: now_ns,
            unix_time_ms: (now_ns / 1_000_000) as i64,
        };
        let request = self.venue_request(side, action, &sized, now_ns);
        let outcome = match self
            .gateway
            .submit(&request, clock, self.config.max_429_retries)
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                if error.blocks_further_submits() {
                    self.note_venue_failure(error.venue_status().unwrap_or(0), error.to_string());
                } else if let Some(status) = error.venue_status() {
                    self.last_venue_status = status;
                    self.last_venue_reason = error.to_string();
                }
                return Err(error.into());
            }
        };
        self.last_venue_status = 201;
        self.last_venue_reason = "accepted".into();
        if let crate::execution_engine::SubmissionOutcome::AcceptedForProcessing {
            order_id,
            mut filled_quantity,
            mut remaining_quantity,
            mut fill_price,
            mut fill_fee,
            ..
        } = outcome
        {
            // R1.1 (N1): the create-response average_fill_price is YES-terms even
            // for a NO order (encode_order maps NO onto the YES ask). Convert it
            // to side-terms (1 - p_yes) so the side-terms ledger books the real
            // NO cost. The refresh_live_order path below reads no_price_dollars
            // (already side-terms) and overwrites this value when it runs; it
            // must not be converted again, and sized.limit_price stays untouched.
            if side == ContractSide::No {
                fill_price = fill_price.map(|p_yes| Decimal::ONE - p_yes);
            }
            self.live_order_intents
                .insert(order_id.clone(), LiveOrderIntent { side, action });
            if self.mode == RuntimeMode::Live
                && self.gateway.kind() == GatewayKind::KalshiV2
                && filled_quantity <= Decimal::ZERO
            {
                if let Some(refreshed) = self.refresh_live_order(&order_id).await {
                    filled_quantity = refreshed.filled;
                    remaining_quantity = refreshed.remaining;
                    if refreshed.price.is_some() {
                        fill_price = refreshed.price;
                    }
                    if refreshed.average_fee.is_some() {
                        fill_fee = refreshed.average_fee;
                    }
                }
            }
            let already_applied = self.live_applied_quantity(&order_id, side, action);
            let new_quantity = (filled_quantity - already_applied).max(Decimal::ZERO);
            if new_quantity > Decimal::ZERO {
                let price = fill_price.unwrap_or(sized.limit_price);
                let venue_fee = fill_fee;
                self.apply_external_fill_with_venue_fee(
                    &format!("venue-fill-{order_id}"),
                    &order_id,
                    side,
                    action,
                    price,
                    new_quantity,
                    venue_fee,
                )?;
                if action == OrderAction::Sell {
                    // R3.2 churn brake input: this side's last exit price/time.
                    self.last_exit
                        .insert((self.generation.generation.clone(), side), (price, now_ns));
                }
                self.record_live_fill(&order_id, side, action, new_quantity, true);
                self.record(
                    DecisionKind::Hold,
                    &format!(
                        "venue fill {new_quantity} {:?} {:?} @ {price}",
                        action, side
                    ),
                    now_ns,
                );
                if self.mode == RuntimeMode::Live {
                    let _ = self.refresh_live_account().await;
                }
            }
            let paper = self.gateway.kind() == GatewayKind::EventDrivenPaper;
            let ioc = matches!(
                request.time_in_force,
                VenueTimeInForce::ImmediateOrCancel | VenueTimeInForce::FillOrKill
            );
            // Paper submit is never a fill. Track the resting paper order so a
            // later eligible book can match it. Live IOC with remaining 0 is
            // finished — do not leave it in open_orders or later enters stall.
            if paper {
                self.open_orders.push(TrackedOrder {
                    order_id: order_id.clone(),
                    side,
                    action,
                    quantity: sized.quantity,
                    filled: Decimal::ZERO,
                    limit: sized.limit_price,
                    submitted_ns: now_ns,
                    generation: self.generation.generation.clone(),
                });
            } else if remaining_quantity > Decimal::ZERO && !ioc {
                self.open_orders.push(TrackedOrder {
                    order_id: order_id.clone(),
                    side,
                    action,
                    quantity: remaining_quantity,
                    filled: filled_quantity,
                    limit: sized.limit_price,
                    submitted_ns: now_ns,
                    generation: self.generation.generation.clone(),
                });
            } else if remaining_quantity > Decimal::ZERO && ioc {
                if self.gateway.cancel(&order_id, clock).await.is_err() {
                    self.open_orders.push(TrackedOrder {
                        order_id: order_id.clone(),
                        side,
                        action,
                        quantity: remaining_quantity,
                        filled: filled_quantity,
                        limit: sized.limit_price,
                        submitted_ns: now_ns,
                        generation: self.generation.generation.clone(),
                    });
                }
            }
            if paper && self.config.strategy == StrategyMode::TerminalBridge {
                // A terminal IOC is evaluated against the decision book only.
                // The paper gateway still receives a later monotonic timestamp
                // so submit is not reclassified as a fill, but no later market
                // observation is allowed to change the selected sample.
                let _ = self.gateway.advance_paper(GatewayClock {
                    monotonic_ns: now_ns.saturating_add(1),
                    unix_time_ms: clock.unix_time_ms,
                });
                if let Some(decision_book) = self.books.clone() {
                    let _ = self
                        .match_paper_orders(&decision_book, now_ns.saturating_add(2))
                        .await;
                }
                self.open_orders.clear();
                if self.owner.snapshot().quantity <= Decimal::ZERO {
                    self.record(
                        DecisionKind::Refuse,
                        "terminal paper IOC expired without a decision-book fill",
                        now_ns,
                    );
                }
            }
            let _ = self.gateway.advance_paper(GatewayClock {
                monotonic_ns: now_ns.saturating_add(2),
                unix_time_ms: clock.unix_time_ms,
            });
        }
        Ok(())
    }

    async fn match_paper_orders(
        &mut self,
        market: &ExecutableMarketState,
        source_ns: u64,
    ) -> anyhow::Result<()> {
        let orders = self.open_orders.clone();
        for (index, order) in orders.iter().enumerate() {
            let fill_id = format!("paper-fill-{}-{source_ns}", order.order_id);
            if let Some(VenueEvent::Fill {
                price,
                quantity,
                exact_fee: _,
                ..
            }) = self.gateway.match_paper_from_later_book(
                &order.order_id,
                order.side,
                order.action,
                order.limit,
                order.submitted_ns,
                market,
                source_ns,
                &fill_id,
            )? {
                self.ledger.apply_fill(
                    fill_id,
                    &order.order_id,
                    order.side,
                    order.action,
                    price,
                    quantity,
                    crate::account::LiquidityRole::Taker,
                    &self.fee_model(),
                )?;
                if order.action == OrderAction::Sell {
                    // R3.2 churn brake input (paper/replay path).
                    self.last_exit.insert(
                        (self.generation.generation.clone(), order.side),
                        (price, source_ns),
                    );
                }
                let signed = match (order.side, order.action) {
                    (ContractSide::Yes, OrderAction::Buy)
                    | (ContractSide::No, OrderAction::Sell) => quantity,
                    (ContractSide::Yes, OrderAction::Sell)
                    | (ContractSide::No, OrderAction::Buy) => -quantity,
                };
                let _ = signed;
                self.owner
                    .apply_inventory(self.ledger.exact.gross_yes, self.ledger.exact.gross_no);
                if let Some(open) = self.open_orders.get_mut(index) {
                    if quantity >= open.quantity {
                        open.quantity = Decimal::ZERO;
                    } else {
                        open.quantity -= quantity;
                    }
                }
            }
        }
        self.open_orders
            .retain(|order| order.quantity > Decimal::ZERO);
        // R3.1: the serial-flip open now lives in PhysicalSideOwner::decide so it
        // fires in Live as well as Paper/Replay (was Paper-only here, which is
        // why live re-derived `wanted` from the parent sign and re-bought the
        // side just sold). decide_and_act runs right after this on the same book.
        Ok(())
    }

    pub fn apply_external_fill(
        &mut self,
        fill_id: &str,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
    ) -> anyhow::Result<()> {
        self.apply_external_fill_with_venue_fee(
            fill_id, order_id, side, action, price, quantity, None,
        )
    }

    pub fn apply_external_fill_with_venue_fee(
        &mut self,
        fill_id: &str,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
        venue_fee: Option<Decimal>,
    ) -> anyhow::Result<()> {
        self.ledger.apply_fill_with_venue_fee(
            fill_id,
            order_id,
            side,
            action,
            price,
            quantity,
            crate::account::LiquidityRole::Taker,
            &self.fee_model(),
            venue_fee,
        )?;
        self.owner
            .apply_inventory(self.ledger.exact.gross_yes, self.ledger.exact.gross_no);
        if self.config.strategy == StrategyMode::TerminalBridge && action == OrderAction::Buy {
            self.terminal.mark_holding();
        }
        Ok(())
    }

    /// GET `/portfolio/orders/{id}` and apply a fill if the create response omitted it.
    pub async fn refresh_live_order(&mut self, order_id: &str) -> Option<LiveOrderRefresh> {
        let side = self
            .live_order_intents
            .get(order_id)
            .map(|intent| intent.side);
        self.refresh_live_order_for_side(order_id, side).await
    }

    async fn refresh_live_order_for_side(
        &mut self,
        order_id: &str,
        side: Option<ContractSide>,
    ) -> Option<LiveOrderRefresh> {
        if self.gateway.kind() != GatewayKind::KalshiV2 {
            return None;
        }
        let timestamp_ms = chrono::Utc::now().timestamp_millis().to_string();
        let snap = match self.gateway.get_order(order_id, timestamp_ms).await {
            Ok(Some(snap)) => snap,
            _ => return None,
        };
        Some(LiveOrderRefresh {
            filled: parse_dec(&snap.fill_count_fp),
            remaining: parse_dec(&snap.remaining_count_fp),
            price: side.and_then(|side| {
                first_price(side, &snap.yes_price_dollars, &snap.no_price_dollars)
            }),
            average_fee: average_fee_from_snapshot(&snap),
            status: snap.status.unwrap_or_default(),
        })
    }

    async fn refresh_live_order_list(&mut self) -> anyhow::Result<()> {
        self.refresh_tracked_live_orders().await
    }

    async fn refresh_tracked_live_orders(&mut self) -> anyhow::Result<()> {
        if self.gateway.kind() != GatewayKind::KalshiV2 {
            return Ok(());
        }
        let orders = self.open_orders.clone();
        for (index, order) in orders.iter().enumerate() {
            let Some(refreshed) = self
                .refresh_live_order_for_side(&order.order_id, Some(order.side))
                .await
            else {
                continue;
            };
            let already_applied =
                self.live_applied_quantity(&order.order_id, order.side, order.action);
            let delta = (refreshed.filled - already_applied).max(Decimal::ZERO);
            if delta > Decimal::ZERO {
                let price = refreshed.price.unwrap_or(order.limit);
                if self
                    .apply_external_fill_with_venue_fee(
                        &format!("venue-refresh-{}-{}", order.order_id, refreshed.filled),
                        &order.order_id,
                        order.side,
                        order.action,
                        price,
                        delta,
                        refreshed.average_fee,
                    )
                    .is_ok()
                {
                    self.record_live_fill(&order.order_id, order.side, order.action, delta, true);
                }
            }
            if let Some(open) = self.open_orders.get_mut(index) {
                open.filled = refreshed.filled;
                open.quantity = refreshed.remaining;
                if refreshed.remaining <= Decimal::ZERO
                    || refreshed.status == "executed"
                    || refreshed.status == "canceled"
                {
                    open.quantity = Decimal::ZERO;
                }
            }
        }
        self.open_orders
            .retain(|order| order.quantity > Decimal::ZERO);
        Ok(())
    }

    async fn refresh_live_fills(&mut self) -> anyhow::Result<()> {
        if self.gateway.kind() != GatewayKind::KalshiV2 {
            return Ok(());
        }
        let ticker = self.generation.ticker.clone();
        if ticker == "unbound" || ticker.is_empty() {
            return Ok(());
        }
        let mut cursor: Option<String> = None;
        for _ in 0..8 {
            let timestamp_ms = chrono::Utc::now().timestamp_millis().to_string();
            let Some(page) = self
                .gateway
                .get_fills_page(&ticker, timestamp_ms, cursor.as_deref())
                .await?
            else {
                return Ok(());
            };
            let next_cursor = page.cursor.clone();
            for fill in page.fills {
                if fill.ticker != ticker && fill.market_ticker != ticker {
                    continue;
                }
                if self.seen_live_fill_ids.contains(&fill.fill_id)
                    || self.ledger.exact.fills_by_id.contains_key(&fill.fill_id)
                {
                    continue;
                }
                let Some(intent) = self.live_order_intents.get(&fill.order_id).copied() else {
                    // A fill without a tracked order has no trustworthy action.
                    // Do not infer buy/sell from the same-bit book fields.
                    continue;
                };
                let Some((side, action)) = fill_side_action(&fill, intent) else {
                    continue;
                };
                let quantity = parse_dec(&fill.count_fp);
                if quantity <= Decimal::ZERO {
                    continue;
                }
                let covered_quantity =
                    self.synthetic_covered_quantity(&fill.order_id, side, action, quantity);
                let quantity_to_apply = quantity - covered_quantity;
                if quantity_to_apply <= Decimal::ZERO {
                    self.consume_synthetic_coverage(&fill.order_id, side, action, quantity);
                    self.seen_live_fill_ids.insert(fill.fill_id.clone());
                    continue;
                }
                let price = match side {
                    ContractSide::Yes => parse_dec(&fill.yes_price_dollars),
                    ContractSide::No => parse_dec(&fill.no_price_dollars),
                };
                let venue_fee = Decimal::from_str(fill.fee_cost.trim())
                    .ok()
                    .and_then(|fee| {
                        if quantity > Decimal::ZERO {
                            Some(fee / quantity)
                        } else {
                            None
                        }
                    });
                if self
                    .apply_external_fill_with_venue_fee(
                        &fill.fill_id,
                        &fill.order_id,
                        side,
                        action,
                        price,
                        quantity_to_apply,
                        venue_fee,
                    )
                    .is_ok()
                {
                    self.consume_synthetic_coverage(&fill.order_id, side, action, covered_quantity);
                    self.seen_live_fill_ids.insert(fill.fill_id.clone());
                    self.record_live_fill(&fill.order_id, side, action, quantity_to_apply, false);
                }
            }
            if next_cursor.is_empty() || cursor.as_deref() == Some(next_cursor.as_str()) {
                break;
            }
            cursor = Some(next_cursor);
        }
        Ok(())
    }

    fn live_applied_quantity(
        &self,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
    ) -> Decimal {
        self.live_fill_coverage
            .iter()
            .filter(|coverage| {
                coverage.order_id == order_id && coverage.side == side && coverage.action == action
            })
            .map(|coverage| coverage.applied_quantity)
            .sum()
    }

    fn record_live_fill(
        &mut self,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
        synthetic: bool,
    ) {
        if quantity <= Decimal::ZERO {
            return;
        }
        if let Some(coverage) = self.live_fill_coverage.iter_mut().find(|coverage| {
            coverage.order_id == order_id && coverage.side == side && coverage.action == action
        }) {
            coverage.applied_quantity += quantity;
            if synthetic {
                coverage.unmatched_synthetic_quantity += quantity;
            }
            return;
        }
        self.live_fill_coverage.push(LiveFillCoverage {
            order_id: order_id.to_owned(),
            side,
            action,
            applied_quantity: quantity,
            unmatched_synthetic_quantity: if synthetic { quantity } else { Decimal::ZERO },
        });
    }

    fn synthetic_covered_quantity(
        &self,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
    ) -> Decimal {
        let covered = self
            .live_fill_coverage
            .iter()
            .filter(|coverage| {
                coverage.order_id == order_id && coverage.side == side && coverage.action == action
            })
            .map(|coverage| coverage.unmatched_synthetic_quantity)
            .sum::<Decimal>();
        covered.min(quantity)
    }

    fn consume_synthetic_coverage(
        &mut self,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
    ) {
        let mut remaining = quantity;
        for coverage in self.live_fill_coverage.iter_mut().filter(|coverage| {
            coverage.order_id == order_id && coverage.side == side && coverage.action == action
        }) {
            if remaining <= Decimal::ZERO {
                break;
            }
            let matched = coverage.unmatched_synthetic_quantity.min(remaining);
            coverage.unmatched_synthetic_quantity -= matched;
            remaining -= matched;
        }
    }

    fn drop_filled_or_stale_orders(&mut self, now_ns: u64) {
        let live = self.mode == RuntimeMode::Live;
        self.open_orders.retain(|order| {
            let stale = live && now_ns.saturating_sub(order.submitted_ns) > SAME_SIDE_STALE_NS;
            order.quantity > Decimal::ZERO && !stale
        });
    }

    fn order_is_stale(&self, order: &TrackedOrder, now_ns: u64) -> bool {
        if self.mode != RuntimeMode::Live {
            return false;
        }
        now_ns.saturating_sub(order.submitted_ns) > SAME_SIDE_STALE_NS
    }

    pub fn start_live_with_transport(
        &mut self,
        transport: Arc<dyn crate::execution_engine::kalshi::KalshiTransport>,
        signer: crate::execution_engine::kalshi::RsaPssSigner,
    ) {
        self.gateway = HarvestGateway::live_with_transport(transport, signer);
        self.mode = RuntimeMode::Live;
        self.kill = false;
        self.constructed.gateway = "KalshiV2Gateway";
        // R2.3: clear only the stop-flip CUSUM coords on On.
        self.owner.clear_stop_flip_state();
        self.record(
            DecisionKind::Flat,
            "On: live trading at current allocation",
            0,
        );
    }

    pub fn track_order_for_test(
        &mut self,
        order_id: impl Into<String>,
        side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
        submitted_ns: u64,
    ) {
        let order_id = order_id.into();
        self.open_orders.push(TrackedOrder {
            order_id: order_id.clone(),
            side,
            action,
            quantity,
            filled: Decimal::ZERO,
            limit: Decimal::new(5, 1),
            submitted_ns,
            generation: self.generation.generation.clone(),
        });
        self.live_order_intents
            .insert(order_id, LiveOrderIntent { side, action });
    }

    pub fn apply_recon_bundle(
        &mut self,
        bundle: &V2ReconciliationBundle,
    ) -> anyhow::Result<ReconReport> {
        apply_bundle(&self.generation.ticker, bundle, &mut self.ledger).map_err(anyhow::Error::msg)
    }

    pub fn owned_order_ids(&self) -> Vec<String> {
        self.open_orders
            .iter()
            .map(|order| order.order_id.clone())
            .collect()
    }

    pub fn recover_terminal_flat(&mut self) {
        self.kill = false;
        self.freeze = false;
        self.owner
            .reset_generation(self.generation.generation.clone());
        self.record(
            DecisionKind::Flat,
            "terminal Flat recovered in-process",
            self.last_now_ns,
        );
    }

    pub fn calibrated_quantity(&self) -> Option<Decimal> {
        let market = self.books.as_ref()?;
        let side = self
            .owner
            .snapshot()
            .desired_side
            .or(self.owner.snapshot().side)?;
        size_selected_side(
            side,
            OrderAction::Buy,
            self.config.allocation,
            self.quantity_increment(),
            self.venue_balance.unwrap_or(self.config.balance),
            market,
            &self.fee_model(),
            side,
            None,
        )
        .ok()
        .map(|decision| decision.quantity)
    }

    pub fn cap_semantics_zero_fails(&self, allocation: Decimal, price: Decimal) -> bool {
        matches!(
            size_as_hard_cap(allocation, price, self.quantity_increment()),
            Err(SizeError::CapSemanticsZero)
        )
    }

    fn quantity_increment(&self) -> Decimal {
        self.books
            .as_ref()
            .map(|market| market.quantity_increment)
            .or_else(|| {
                self.discovery
                    .as_ref()
                    .map(|discovery| discovery.price_convention.quantity_increment)
            })
            .unwrap_or(Decimal::new(1, 2))
    }

    fn fee_model(&self) -> QuadraticFeeModel {
        self.discovery
            .as_ref()
            .map(|discovery| discovery.fee_model.clone())
            .unwrap_or_else(default_fee_model)
    }

    /// R3.2: returns Some(reason) if this Buy must be refused by the min-edge
    /// gate (headroom or churn). Cost-derived, not a magic price band.
    fn entry_edge_refusal(
        &self,
        market: &ExecutableMarketState,
        side: ContractSide,
        sized: &SizeDecision,
        now_ns: u64,
    ) -> Option<String> {
        use crate::order_book::ExecutablePath;
        let (buy_path, sell_path) = match side {
            ContractSide::Yes => (ExecutablePath::YesBuy, ExecutablePath::YesSell),
            ContractSide::No => (ExecutablePath::NoBuy, ExecutablePath::NoSell),
        };
        let side_ask = market
            .curve(buy_path)
            .levels
            .first()
            .map(|level| level.price)?;
        let side_bid = market
            .curve(sell_path)
            .levels
            .first()
            .map(|level| level.price)?;
        let spread = (side_ask - side_bid).max(Decimal::ZERO);
        // Side-terms worst price actually walked to.
        let p_s = sized.limit_price;
        let payout = Decimal::ONE - p_s;
        let cost = cost_rt(p_s, spread);
        // 1. Headroom: the max payout cannot pay the round trip.
        if payout <= cost {
            return Some(format!(
                "edge headroom refuse: max payout {payout} <= cost_rt {cost} (P_s={p_s} spr={spread})"
            ));
        }
        // 2. Churn brake: within 10s of this side's exit and not improved by cost_rt.
        if let Some((last_price, last_ns)) = self
            .last_exit
            .get(&(self.generation.generation.clone(), side))
        {
            let elapsed_ns = now_ns.saturating_sub(*last_ns);
            let improvement = *last_price - p_s; // cheaper re-entry is positive
            if elapsed_ns < 10_000_000_000 && improvement < cost {
                return Some(format!(
                    "edge churn refuse: re-enter {side:?} at {p_s} only improved {improvement} < cost_rt {cost} within {}s of exit at {last_price}",
                    elapsed_ns / 1_000_000_000
                ));
            }
        }
        None
    }

    fn venue_request(
        &mut self,
        side: ContractSide,
        action: OrderAction,
        sized: &SizeDecision,
        now_ns: u64,
    ) -> VenueOrderRequest {
        self.next_client += 1;
        VenueOrderRequest {
            market_ticker: self.generation.ticker.clone(),
            market_generation: self.generation.generation.clone(),
            transition_id: format!("{}:{}", self.generation.generation, self.next_client),
            target_version: self.next_client,
            client_order_id: uuid::Uuid::new_v4().to_string(),
            contract_side: side,
            action,
            quantity: sized.quantity,
            limit_price: sized.limit_price,
            time_in_force: VenueTimeInForce::ImmediateOrCancel,
            post_only: false,
            self_trade_prevention: SelfTradePrevention::TakerAtCross,
            cancel_order_on_pause: true,
            reduce_only: action == OrderAction::Sell,
            order_group_id: None,
            subaccount: None,
            expiration_unix_seconds: None,
        }
        .tap_now(now_ns)
    }

    fn record(&mut self, kind: DecisionKind, reason: &str, source_ns: u64) {
        self.decisions.record(DecisionTrace {
            kind,
            reason: reason.to_owned(),
            generation: self.generation.generation.clone(),
            source_ns,
        });
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountView {
    pub ticker: String,
    pub generation: String,
    pub cash: Decimal,
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub fees: Decimal,
    pub cycles: usize,
}

/// R3.2: taker fee per contract at YES-terms price p (Kalshi quadratic
/// 0.07*p*(1-p)), ceil to the 0.0001 grid. Symmetric in p and 1-p, so a
/// side-terms price may be passed directly.
fn fee_unit(p_yes: Decimal) -> Decimal {
    let raw = Decimal::new(7, 2) * p_yes * (Decimal::ONE - p_yes);
    let incr = Decimal::new(1, 4);
    (raw / incr).ceil() * incr
}

/// R3.2: round-trip floor cost per contract = spread + 2 * fee_unit. What a
/// buy-then-sell must beat before any profit.
fn cost_rt(p_yes: Decimal, spread: Decimal) -> Decimal {
    spread + Decimal::from(2u32) * fee_unit(p_yes)
}

fn default_fee_model() -> QuadraticFeeModel {
    QuadraticFeeModel {
        fee_type: "quadratic_contract_fee".into(),
        maker_coefficient: Decimal::new(175, 4),
        taker_coefficient: Decimal::new(7, 2),
        multiplier: Decimal::ONE,
        centicent_increment: Decimal::new(1, 4),
        // R1.2: venue keeps 4-dp balances; a 0.01 floor bleeds
        // a phantom cent per fill at 0.10-0.21 size. Align to 0.0001.
        balance_increment: Decimal::new(1, 4),
        rebate_increment: Decimal::new(1, 4),
        source_hash: "harvest-default-fee".into(),
    }
}

fn load_live_credentials(config: &HarvestConfig) -> anyhow::Result<(String, String)> {
    if let (Ok(key), Ok(path)) = (
        std::env::var("KALSHI_API_KEY_ID"),
        std::env::var("KALSHI_PRIVATE_KEY_PATH"),
    ) {
        let pem = std::fs::read_to_string(path)?;
        return Ok((key, pem));
    }
    if let (Some(id_path), Some(pem_path)) = (&config.key_id_path, &config.private_key_path) {
        let key = std::fs::read_to_string(id_path)?.trim().to_owned();
        let pem = std::fs::read_to_string(pem_path)?;
        return Ok((key, pem));
    }
    let home = std::env::var("HOME")?;
    let dir = PathBuf::from(home).join(".config/hype-harvest");
    let key = std::fs::read_to_string(dir.join("kalshi-key-id"))?
        .trim()
        .to_owned();
    let pem = std::fs::read_to_string(dir.join("kalshi-private-key.pem"))?;
    Ok((key, pem))
}

trait TapNow {
    fn tap_now(self, _now_ns: u64) -> Self;
}

impl TapNow for VenueOrderRequest {
    fn tap_now(self, _now_ns: u64) -> Self {
        self
    }
}

pub fn wall_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0)
}

fn parse_dec(text: &str) -> Decimal {
    Decimal::from_str(text.trim()).unwrap_or(Decimal::ZERO)
}

fn first_price(side: ContractSide, yes: &str, no: &str) -> Option<Decimal> {
    let price = match side {
        ContractSide::Yes => yes,
        ContractSide::No => no,
    };
    Decimal::from_str(price.trim())
        .ok()
        .filter(|price| *price > Decimal::ZERO)
}

fn average_fee_from_snapshot(snap: &V2OrderSnapshot) -> Option<Decimal> {
    let filled = parse_dec(&snap.fill_count_fp);
    if filled <= Decimal::ZERO {
        return None;
    }
    let taker = snap
        .taker_fees_dollars
        .as_deref()
        .and_then(|text| Decimal::from_str(text.trim()).ok())
        .unwrap_or(Decimal::ZERO);
    let maker = snap
        .maker_fees_dollars
        .as_deref()
        .and_then(|text| Decimal::from_str(text.trim()).ok())
        .unwrap_or(Decimal::ZERO);
    let total = taker + maker;
    if total > Decimal::ZERO {
        Some(total / filled)
    } else {
        None
    }
}

fn fill_side_action(
    fill: &V2FillRecord,
    intent: LiveOrderIntent,
) -> Option<(ContractSide, OrderAction)> {
    // Kalshi's outcome_side/book_side pair identifies the contract and book
    // bit, not the buy/sell action. The tracked order is the source of action.
    let (expected_outcome, expected_book) = match (intent.side, intent.action) {
        (ContractSide::Yes, OrderAction::Buy) => ("yes", "bid"),
        (ContractSide::No, OrderAction::Buy) => ("no", "ask"),
        (ContractSide::Yes, OrderAction::Sell) => ("no", "ask"),
        (ContractSide::No, OrderAction::Sell) => ("yes", "bid"),
    };
    let outcome = fill.outcome_side.as_deref().unwrap_or("");
    let book = fill.book_side.as_deref().unwrap_or("");
    if (!outcome.is_empty() && !outcome.eq_ignore_ascii_case(expected_outcome))
        || (!book.is_empty() && !book.eq_ignore_ascii_case(expected_book))
    {
        return None;
    }
    Some((intent.side, intent.action))
}
