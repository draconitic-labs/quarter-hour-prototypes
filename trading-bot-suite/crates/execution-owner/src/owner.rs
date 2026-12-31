use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use bot_domain::{
    Ambiguity, ClientOrderId, EntryTimeInForce, ExitTimeInForce, MoneyMicros, OrderAction, Outcome,
    OwnedLifecycle, OwnedOrder, OwnedPositionBasis, PriceDirection, PriceMicros, PriceRangeSet,
    QuantityCenticontracts, QuantityRounding, RuntimeState, TargetDecision, TargetSide,
    is_selected_leg_id,
};
use kalshi_runtime::OrderTimeInForce;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::lease::{LeaseError, WriterLease};
use crate::sizing::{entry_debit, notional, size_for_calibration};
use crate::state::{OwnerState, PositionState};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRequest {
    pub client_order_id: String,
    pub ticker: String,
    pub outcome: Outcome,
    pub action: OrderAction,
    pub price: PriceMicros,
    pub quantity: QuantityCenticontracts,
    pub time_in_force: OrderTimeInForce,
    pub reduce_only: bool,
}

const fn venue_time_in_force(value: EntryTimeInForce) -> OrderTimeInForce {
    match value {
        EntryTimeInForce::GoodTillCanceled => OrderTimeInForce::GoodTillCanceled,
        EntryTimeInForce::ImmediateOrCancel => OrderTimeInForce::ImmediateOrCancel,
    }
}

const fn venue_exit_time_in_force(value: ExitTimeInForce) -> OrderTimeInForce {
    match value {
        ExitTimeInForce::GoodTillCanceled => OrderTimeInForce::GoodTillCanceled,
        ExitTimeInForce::ImmediateOrCancel => OrderTimeInForce::ImmediateOrCancel,
    }
}

fn scale_structural_notional(
    value: MoneyMicros,
    new_quantity: QuantityCenticontracts,
    old_quantity: QuantityCenticontracts,
) -> MoneyMicros {
    if value.raw() <= 0 || new_quantity.is_zero() || old_quantity.is_zero() {
        return MoneyMicros::ZERO;
    }
    let scaled = i128::from(value.raw()).saturating_mul(i128::from(new_quantity.raw()))
        / i128::from(old_quantity.raw());
    MoneyMicros::from_raw(i64::try_from(scaled).unwrap_or(i64::MAX))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationResult {
    Accepted {
        exchange_order_id: Option<String>,
        filled: QuantityCenticontracts,
        remaining: QuantityCenticontracts,
    },
    DefinitiveRejected {
        code: String,
    },
    Conflict {
        code: String,
    },
    RateLimited {
        code: String,
    },
    Ambiguous {
        operation: String,
    },
}

impl Default for MutationResult {
    fn default() -> Self {
        Self::Accepted {
            exchange_order_id: None,
            filled: QuantityCenticontracts::ZERO,
            remaining: QuantityCenticontracts::ZERO,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExchangeView {
    pub yes_position: QuantityCenticontracts,
    pub no_position: QuantityCenticontracts,
    pub owned_orders: Vec<OwnedOrder>,
    pub unowned_position_conflict: bool,
    pub available_balance: Option<bot_domain::MoneyMicros>,
    pub resolved_client_order_ids: Vec<String>,
    pub open_orders_complete: bool,
    pub last_fill: Option<String>,
}

pub trait Gateway {
    fn create(&mut self, request: CreateRequest) -> MutationResult;
    fn cancel(&mut self, order: &OwnedOrder) -> MutationResult;
    fn reconcile(&mut self, bot_id: &str, ticker: &str) -> Result<ExchangeView, String>;

    fn set_known_exchange_order_ids(&mut self, _ids: &[String]) {}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerEvent {
    LeaseUnavailable(String),
    Created(String),
    Reconciled,
    Cancelled(String),
    Flattening(Outcome, QuantityCenticontracts),
    WaitingForFlat,
    AmbiguousBlocked,
    Flat,
    RateLimited {
        code: String,
        retry_after_ms: u64,
    },
    /// The venue definitively declined a create, so no mutation is ambiguous
    /// and no exposure was created by this intent. Selected structural
    /// controllers may consume this as submission evidence and remain live.
    SubmissionRejected {
        action: OrderAction,
        code: String,
    },
    Fault(String),
}

#[derive(Debug, Error)]
pub enum OwnerError {
    #[error("writer lease error: {0}")]
    Lease(#[from] LeaseError),
    #[error("gateway rejected a state transition: {0}")]
    Transition(String),
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default)]
struct OwnershipLedger {
    client_order_ids: Vec<String>,
    exchange_order_ids: Vec<String>,
    pending_client_order_ids: Vec<String>,
    /// Legacy single-slot field retained only for an on-disk migration.
    pending_client_order_id: Option<String>,
    pending_cancel_exchange_order_ids: Vec<String>,
    owned_lifecycle: Option<OwnedLifecycle>,
    /// Market owning any unresolved mutation/lifecycle state. Older ledgers
    /// omit it and require an explicit one-time evidence-backed migration.
    market_ticker: Option<String>,
}

const SELECTED_PERSISTENCE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
struct CreateIntentLedger {
    schema_version: u32,
    pending_client_order_ids: Vec<String>,
    market_ticker: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default)]
struct ContinuitySnapshot {
    schema_version: u32,
    client_order_ids: Vec<String>,
    exchange_order_ids: Vec<String>,
    owned_lifecycle: Option<OwnedLifecycle>,
    market_ticker: Option<String>,
}

enum ContinuityMessage {
    Wake,
    Flush(SyncSender<Result<(), String>>),
    Stop,
}

struct ContinuityWriter {
    latest: Arc<Mutex<Option<ContinuitySnapshot>>>,
    failure: Arc<Mutex<Option<String>>>,
    sender: SyncSender<ContinuityMessage>,
    join: Option<JoinHandle<()>>,
}

impl ContinuityWriter {
    fn start(path: PathBuf, process_nonce: String) -> Result<Self, OwnerError> {
        let latest = Arc::new(Mutex::new(None));
        let failure = Arc::new(Mutex::new(None));
        let (sender, receiver) = mpsc::sync_channel(1);
        let worker_latest = latest.clone();
        let worker_failure = failure.clone();
        let join = std::thread::Builder::new()
            .name("suite-selected-continuity".to_owned())
            .spawn(move || {
                while let Ok(message) = receiver.recv() {
                    let stop = matches!(message, ContinuityMessage::Stop);
                    let flush_ack = match message {
                        ContinuityMessage::Flush(ack) => Some(ack),
                        ContinuityMessage::Wake | ContinuityMessage::Stop => None,
                    };
                    let snapshot = worker_latest
                        .lock()
                        .map_err(|_| "continuity snapshot state poisoned".to_owned())
                        .map(|mut latest| latest.take());
                    let (result, attempted_write) = match snapshot {
                        Ok(Some(snapshot)) => (
                            write_json_atomic(
                                &path,
                                &snapshot,
                                &format!("continuity-{process_nonce}"),
                                false,
                            ),
                            true,
                        ),
                        Ok(None) => (Ok(()), false),
                        Err(error) => (Err(error), false),
                    };
                    if let Ok(mut failure) = worker_failure.lock()
                        && (attempted_write || result.is_err())
                    {
                        *failure = result.as_ref().err().cloned();
                    }
                    if let Some(ack) = flush_ack {
                        let _ = ack.send(result);
                    }
                    if stop {
                        break;
                    }
                }
            })
            .map_err(|error| {
                OwnerError::Transition(format!("continuity writer could not start: {error}"))
            })?;
        Ok(Self {
            latest,
            failure,
            sender,
            join: Some(join),
        })
    }

    fn publish(&self, snapshot: ContinuitySnapshot) {
        if let Ok(mut latest) = self.latest.lock() {
            *latest = Some(snapshot);
        } else {
            if let Ok(mut failure) = self.failure.lock() {
                *failure = Some("continuity snapshot state poisoned".to_owned());
            }
            return;
        }
        match self.sender.try_send(ContinuityMessage::Wake) {
            Ok(()) | Err(mpsc::TrySendError::Full(_)) => {}
            Err(mpsc::TrySendError::Disconnected(_)) => {
                if let Ok(mut failure) = self.failure.lock() {
                    *failure = Some("continuity writer disconnected".to_owned());
                }
            }
        }
    }

    fn failure(&self) -> Option<String> {
        self.failure.lock().ok().and_then(|failure| failure.clone())
    }

    fn flush(&self, timeout: Duration) -> Result<(), String> {
        let started = Instant::now();
        let (ack, completed) = mpsc::sync_channel(0);
        let mut message = ContinuityMessage::Flush(ack);
        loop {
            match self.sender.try_send(message) {
                Ok(()) => break,
                Err(mpsc::TrySendError::Full(returned)) if started.elapsed() < timeout => {
                    message = returned;
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    return Err("continuity flush queue remained busy".to_owned());
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err("continuity writer disconnected".to_owned());
                }
            }
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        completed
            .recv_timeout(remaining)
            .map_err(|_| "continuity flush timed out".to_owned())?
    }

    fn shutdown(&mut self, timeout: Duration) -> Result<(), String> {
        let started = Instant::now();
        self.flush(timeout)?;
        let mut message = ContinuityMessage::Stop;
        loop {
            match self.sender.try_send(message) {
                Ok(()) => break,
                Err(mpsc::TrySendError::Full(returned)) if started.elapsed() < timeout => {
                    message = returned;
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    return Err("continuity stop queue remained busy".to_owned());
                }
                Err(mpsc::TrySendError::Disconnected(_)) => break,
            }
        }
        if let Some(join) = self.join.take() {
            while !join.is_finished() && started.elapsed() < timeout {
                std::thread::sleep(Duration::from_millis(1));
            }
            if join.is_finished() {
                join.join()
                    .map_err(|_| "continuity writer panicked during shutdown".to_owned())?;
            } else {
                return Err("continuity writer shutdown timed out".to_owned());
            }
        }
        Ok(())
    }
}

impl Drop for ContinuityWriter {
    fn drop(&mut self) {
        let _ = self.sender.try_send(ContinuityMessage::Stop);
        self.join.take();
    }
}

pub struct ExecutionOwner<G> {
    pub bot_id: String,
    pub ticker: String,
    pub state: OwnerState,
    pub gateway: G,
    lease: Option<WriterLease>,
    process_nonce: String,
    sequence: u64,
    pub quantity_step: QuantityCenticontracts,
    pub max_quantity: QuantityCenticontracts,
    pub quantity_rounding: QuantityRounding,
    pub available_balance: bot_domain::MoneyMicros,
    pub fees: kalshi_runtime::FeeSchedule,
    pub maker_fees: kalshi_runtime::FeeSchedule,
    pub liquidation_yes_price: PriceMicros,
    pub liquidation_no_price: PriceMicros,
    pub price_ranges: Option<PriceRangeSet>,
    ownership_path: Option<PathBuf>,
    create_intent_path: Option<PathBuf>,
    continuity_path: Option<PathBuf>,
    continuity_writer: Option<ContinuityWriter>,
    persistence_writes_enabled: bool,
    selected_profile: bool,
    selected_persistence_finalized: bool,
    known_client_order_ids: Vec<String>,
    known_exchange_order_ids: Vec<String>,
    pending_create_ids: Vec<String>,
    recovery_market_ticker: Option<String>,
    mutation_retry_not_before: Option<Instant>,
    rate_limit_backoff: Duration,
}

impl<G: Gateway> ExecutionOwner<G> {
    pub fn new(bot_id: impl Into<String>, ticker: impl Into<String>, gateway: G) -> Self {
        let bot_id = bot_id.into();
        Self {
            selected_profile: is_selected_leg_id(&bot_id),
            bot_id,
            ticker: ticker.into(),
            state: OwnerState::default(),
            gateway,
            lease: None,
            process_nonce: Uuid::new_v4().simple().to_string()[..10].to_owned(),
            sequence: 0,
            quantity_step: QuantityCenticontracts::from_decimal("0.01")
                .expect("constant quantity step"),
            // The fixed-point domain is the only local representation bound.
            // Actual account buying power, venue quantity step/capability, and
            // selected-side visible capacity constrain each live order.
            max_quantity: QuantityCenticontracts::from_raw(i64::MAX),
            quantity_rounding: QuantityRounding::Nearest,
            // No account view means no buying power. Production and simulation
            // both install an explicit balance before mutations are eligible.
            available_balance: bot_domain::MoneyMicros::ZERO,
            fees: kalshi_runtime::FeeSchedule::default(),
            maker_fees: kalshi_runtime::LiquidityFeeSchedule::default().maker,
            liquidation_yes_price: PriceMicros::from_decimal("0.01")
                .expect("constant liquidation price"),
            liquidation_no_price: PriceMicros::from_decimal("0.01")
                .expect("constant liquidation price"),
            price_ranges: None,
            ownership_path: None,
            create_intent_path: None,
            continuity_path: None,
            continuity_writer: None,
            persistence_writes_enabled: true,
            selected_persistence_finalized: false,
            known_client_order_ids: Vec::new(),
            known_exchange_order_ids: Vec::new(),
            pending_create_ids: Vec::new(),
            recovery_market_ticker: None,
            mutation_retry_not_before: None,
            rate_limit_backoff: Duration::from_millis(250),
        }
    }

    pub fn set_persistence_writes_enabled(&mut self, enabled: bool) {
        self.persistence_writes_enabled = enabled;
    }

    pub fn set_selected_profile(&mut self, selected: bool) {
        self.selected_profile = selected;
    }

    pub fn set_ownership_path(&mut self, path: impl Into<PathBuf>) -> Result<(), OwnerError> {
        let path = path.into();
        if self.selected_profile {
            return self.set_selected_ownership_paths(path);
        }
        let mut known_exchange_order_ids = Vec::new();
        if let Ok(text) = fs::read_to_string(&path) {
            let ledger: OwnershipLedger = serde_json::from_str(&text).map_err(|error| {
                OwnerError::Transition(format!("ownership ledger invalid: {error}"))
            })?;
            known_exchange_order_ids.clone_from(&ledger.exchange_order_ids);
            self.pending_create_ids = ledger.pending_client_order_ids;
            if let Some(pending) = ledger.pending_client_order_id
                && !self
                    .pending_create_ids
                    .iter()
                    .any(|known| known == &pending)
            {
                self.pending_create_ids.push(pending);
            }
            self.state.pending_cancel_exchange_order_ids = ledger.pending_cancel_exchange_order_ids;
            self.state.owned_lifecycle = ledger.owned_lifecycle;
            self.recovery_market_ticker = ledger.market_ticker;
            self.sync_ambiguity_state();
            if self.state.ambiguity != Ambiguity::None {
                self.state.runtime = RuntimeState::Faulted;
            }
        } else if path.exists() {
            return Err(OwnerError::Transition(
                "ownership ledger could not be read".to_owned(),
            ));
        }
        self.gateway
            .set_known_exchange_order_ids(&known_exchange_order_ids);
        self.ownership_path = Some(path);
        Ok(())
    }

    fn set_selected_ownership_paths(&mut self, legacy_path: PathBuf) -> Result<(), OwnerError> {
        let intent_path = legacy_path.with_file_name("ownership-intent.json");
        let continuity_path = legacy_path.with_file_name("ownership-continuity.json");
        let legacy = if let Ok(text) = fs::read_to_string(&legacy_path) {
            serde_json::from_str::<OwnershipLedger>(&text).map_err(|error| {
                OwnerError::Transition(format!("legacy ownership ledger invalid: {error}"))
            })?
        } else if legacy_path.exists() {
            return Err(OwnerError::Transition(
                "legacy ownership ledger could not be read".to_owned(),
            ));
        } else {
            OwnershipLedger::default()
        };

        let intent = if let Ok(text) = fs::read_to_string(&intent_path) {
            let intent = serde_json::from_str::<CreateIntentLedger>(&text).map_err(|error| {
                OwnerError::Transition(format!("create-intent ledger invalid: {error}"))
            })?;
            if intent.schema_version != SELECTED_PERSISTENCE_SCHEMA_VERSION {
                return Err(OwnerError::Transition(
                    "create-intent ledger schema is unsupported".to_owned(),
                ));
            }
            intent
        } else if intent_path.exists() {
            return Err(OwnerError::Transition(
                "create-intent ledger could not be read".to_owned(),
            ));
        } else {
            let mut pending = legacy.pending_client_order_ids.clone();
            if let Some(single) = legacy.pending_client_order_id.clone()
                && !pending.iter().any(|known| known == &single)
            {
                pending.push(single);
            }
            CreateIntentLedger {
                schema_version: SELECTED_PERSISTENCE_SCHEMA_VERSION,
                pending_client_order_ids: pending,
                market_ticker: legacy.market_ticker.clone(),
            }
        };

        let continuity = if let Ok(text) = fs::read_to_string(&continuity_path) {
            let continuity =
                serde_json::from_str::<ContinuitySnapshot>(&text).map_err(|error| {
                    OwnerError::Transition(format!("continuity snapshot invalid: {error}"))
                })?;
            if continuity.schema_version != SELECTED_PERSISTENCE_SCHEMA_VERSION {
                return Err(OwnerError::Transition(
                    "continuity snapshot schema is unsupported".to_owned(),
                ));
            }
            continuity
        } else if continuity_path.exists() {
            return Err(OwnerError::Transition(
                "continuity snapshot could not be read".to_owned(),
            ));
        } else {
            ContinuitySnapshot {
                schema_version: SELECTED_PERSISTENCE_SCHEMA_VERSION,
                client_order_ids: legacy.client_order_ids,
                exchange_order_ids: legacy.exchange_order_ids,
                owned_lifecycle: legacy.owned_lifecycle,
                market_ticker: legacy.market_ticker,
            }
        };

        self.pending_create_ids = intent.pending_client_order_ids;
        self.known_client_order_ids = continuity.client_order_ids;
        self.known_exchange_order_ids = continuity.exchange_order_ids;
        self.state.pending_cancel_exchange_order_ids.clear();
        self.state.owned_lifecycle = continuity.owned_lifecycle;
        self.recovery_market_ticker = if self.pending_create_ids.is_empty() {
            continuity.market_ticker
        } else {
            intent.market_ticker
        };
        self.sync_ambiguity_state();
        if self.state.ambiguity != Ambiguity::None {
            self.state.runtime = RuntimeState::Faulted;
        }
        self.gateway
            .set_known_exchange_order_ids(&self.known_exchange_order_ids);
        self.ownership_path = Some(legacy_path);
        self.create_intent_path = Some(intent_path.clone());
        self.continuity_path = Some(continuity_path);

        Ok(())
    }

    fn ensure_selected_continuity_writer(&mut self) {
        if !self.selected_profile
            || !self.persistence_writes_enabled
            || self.lease.is_none()
            || self.continuity_writer.is_some()
        {
            return;
        }
        let Some(path) = self.continuity_path.clone() else {
            return;
        };
        match ContinuityWriter::start(path, self.process_nonce.clone()) {
            Ok(writer) => {
                self.selected_persistence_finalized = false;
                self.continuity_writer = Some(writer);
                self.publish_selected_continuity();
                self.refresh_continuity_status();
            }
            Err(error) => {
                self.state.continuity_degraded = true;
                self.state.continuity_detail = Some(error.to_string());
            }
        }
    }

    #[must_use]
    pub fn recovery_market_ticker(&self) -> Option<&str> {
        self.recovery_market_ticker.as_deref()
    }

    pub fn reconcile_terminal_recovery(
        &mut self,
        ticker: &str,
        view: ExchangeView,
        persist: bool,
    ) -> Result<(), OwnerError> {
        if self.recovery_market_ticker.as_deref() != Some(ticker)
            || !view.yes_position.is_zero()
            || !view.no_position.is_zero()
            || view
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            || view.unowned_position_conflict
        {
            return Err(OwnerError::Transition(
                "terminal recovery proof is incomplete or belongs to another market".to_owned(),
            ));
        }
        self.apply_exchange_view(view);
        self.pending_create_ids.clear();
        self.state.pending_cancel_exchange_order_ids.clear();
        self.state.pending_client_order_id = None;
        self.state.ambiguity = Ambiguity::None;
        self.state.owned_lifecycle = None;
        self.state.enabled = false;
        self.state.runtime = RuntimeState::ReadyOff;
        self.recovery_market_ticker = None;
        if persist {
            if self.selected_profile {
                if self.lease.is_some() {
                    self.write_selected_create_intent(&[])?;
                    self.publish_selected_continuity();
                }
            } else {
                self.persist_pending_sets(&[], &[])?;
            }
        }
        Ok(())
    }

    pub fn set_liquidation_price(&mut self, outcome: Outcome, price: PriceMicros) {
        match outcome {
            Outcome::Yes => self.liquidation_yes_price = price,
            Outcome::No => self.liquidation_no_price = price,
        }
    }

    pub fn set_price_ranges(&mut self, ranges: PriceRangeSet) {
        self.price_ranges = Some(ranges);
    }

    pub fn set_enabled(
        &mut self,
        enabled: bool,
        lease_path: &Path,
    ) -> Result<Vec<OwnerEvent>, OwnerError> {
        if enabled {
            let view = self
                .gateway
                .reconcile(&self.bot_id, &self.ticker)
                .map_err(|error| OwnerError::Transition(format!("reconcile failed: {error}")))?;
            if self.state.ambiguity == Ambiguity::None {
                self.apply_exchange_view(view);
            } else {
                self.resolve_ambiguity_from_view(view)?;
            }
            if self.state.ambiguity != Ambiguity::None {
                return Err(OwnerError::Transition(
                    "an exchange mutation remains ambiguous".to_owned(),
                ));
            }
            if self.state.account_conflict() {
                return Err(OwnerError::Transition("UnownedPositionConflict".to_owned()));
            }
            if self.lease.is_some() {
                self.ensure_selected_continuity_writer();
                self.selected_persistence_finalized = false;
                self.state.enabled = true;
                self.state.runtime = RuntimeState::TradingOn;
                return Ok(vec![OwnerEvent::Reconciled]);
            }
            match WriterLease::acquire(lease_path, self.bot_id.clone()) {
                Ok(lease) => {
                    self.lease = Some(lease);
                    self.ensure_selected_continuity_writer();
                    self.selected_persistence_finalized = false;
                    self.state.enabled = true;
                    self.state.runtime = RuntimeState::TradingOn;
                    Ok(vec![OwnerEvent::Reconciled])
                }
                Err(LeaseError::Unavailable { owner }) => {
                    self.state.enabled = false;
                    Ok(vec![OwnerEvent::LeaseUnavailable(owner)])
                }
                Err(error) => Err(error.into()),
            }
        } else {
            self.state.enabled = false;
            self.cleanup(lease_path)
        }
    }

    /// Reconcile a recovered process and cancel only its still-open owned
    /// orders. Confirmed position and lifecycle state are deliberately kept so
    /// a restart or power interruption cannot be reinterpreted as a structural
    /// sell signal. This is the selected-three startup boundary; explicit Off,
    /// shutdown, rollover, and controller Exit use the ordinary reduction path.
    pub fn stabilize_restart_preserving_position(
        &mut self,
        lease_path: &Path,
    ) -> Result<Vec<OwnerEvent>, OwnerError> {
        let result = self.stabilize_restart_preserving_position_inner(lease_path);
        // This operation always leaves the bot Off. Drop a lease even when a
        // cancel, reconciliation, persistence write, or rate-limit path
        // returns early so a recoverable startup condition cannot strand the
        // only writer authority.
        self.finish_selected_shutdown(Duration::from_millis(250), lease_path);
        self.state.enabled = false;
        result
    }

    fn stabilize_restart_preserving_position_inner(
        &mut self,
        lease_path: &Path,
    ) -> Result<Vec<OwnerEvent>, OwnerError> {
        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(|error| {
                OwnerError::Transition(format!("restart reconcile failed: {error}"))
            })?;
        if self.state.ambiguity == Ambiguity::None {
            self.sync_exchange_view(view);
        } else {
            self.resolve_ambiguity_from_view(view)?;
        }
        self.state.enabled = false;
        if !self.pending_create_ids.is_empty()
            || self.state.ambiguity == Ambiguity::CreateUnknown
            || self.state.unowned_position_conflict
        {
            self.state.runtime = RuntimeState::StoppedWithPosition;
            return Ok(vec![OwnerEvent::AmbiguousBlocked]);
        }

        let open_orders = self
            .state
            .owned_orders
            .iter()
            .filter(|order| !order.remaining_quantity.is_zero())
            .cloned()
            .collect::<Vec<_>>();
        if open_orders.is_empty() {
            self.clear_lifecycle_if_confirmed_flat()?;
            self.state.runtime = if self.state.position.is_flat() {
                RuntimeState::ReadyOff
            } else {
                RuntimeState::StoppedWithPosition
            };
            return Ok(vec![if self.state.position.is_flat() {
                OwnerEvent::Flat
            } else {
                OwnerEvent::Reconciled
            }]);
        }
        if self.lease.is_none() {
            match WriterLease::acquire(lease_path, self.bot_id.clone()) {
                Ok(lease) => {
                    self.lease = Some(lease);
                    self.selected_persistence_finalized = false;
                    self.ensure_selected_continuity_writer();
                }
                Err(LeaseError::Unavailable { owner }) => {
                    self.state.runtime = RuntimeState::StoppedWithPosition;
                    return Ok(vec![OwnerEvent::LeaseUnavailable(owner)]);
                }
                Err(error) => return Err(error.into()),
            }
        }
        if let Some(event) = self.rate_limit_wait_event() {
            self.state.runtime = RuntimeState::StoppedWithPosition;
            return Ok(vec![event]);
        }

        let mut events = Vec::new();
        for order in open_orders {
            let exchange_order_id = self.record_pending_cancel(&order)?;
            match self.gateway.cancel(&order) {
                MutationResult::Accepted { .. } => {
                    self.reset_rate_limit_backoff();
                    events.push(OwnerEvent::Cancelled(order.client_order_id));
                }
                MutationResult::DefinitiveRejected { code } => {
                    self.reset_rate_limit_backoff();
                    self.clear_pending_cancel(&exchange_order_id)?;
                    events.push(OwnerEvent::SubmissionRejected {
                        action: order.action,
                        code,
                    });
                }
                MutationResult::Conflict { .. } | MutationResult::Ambiguous { .. } => {
                    self.state.runtime = RuntimeState::StoppedWithPosition;
                    events.push(OwnerEvent::AmbiguousBlocked);
                    return Ok(events);
                }
                MutationResult::RateLimited { code } => {
                    self.clear_pending_cancel(&exchange_order_id)?;
                    events.push(self.register_rate_limit(code));
                    self.state.runtime = RuntimeState::StoppedWithPosition;
                    return Ok(events);
                }
            }
        }

        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(|error| {
                OwnerError::Transition(format!("restart cancel reconcile failed: {error}"))
            })?;
        self.resolve_ambiguity_from_view(view)?;
        let open_remains = !self.state.pending_cancel_exchange_order_ids.is_empty()
            || self
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero());
        self.state.runtime = if self.state.position.is_flat() && !open_remains {
            self.clear_lifecycle_if_confirmed_flat()?;
            RuntimeState::ReadyOff
        } else {
            RuntimeState::StoppedWithPosition
        };
        events.push(if open_remains {
            OwnerEvent::WaitingForFlat
        } else if self.state.position.is_flat() {
            OwnerEvent::Flat
        } else {
            OwnerEvent::Reconciled
        });
        Ok(events)
    }

    fn persist_observed_liquidation(
        &mut self,
        decision: &TargetDecision,
    ) -> Result<(), OwnerError> {
        if decision.observed_liquidation_limit.is_none()
            && decision.observed_liquidation_notional.is_none()
            && decision.observed_liquidation_proceeds.is_none()
        {
            return Ok(());
        }
        let Some(owned) = self.state.owned_lifecycle.as_ref() else {
            return Ok(());
        };
        let Some(owned_side) = owned.side.outcome() else {
            return Ok(());
        };
        if self.state.position.quantity(owned_side) != owned.quantity
            || decision.requested_quantity != Some(owned.quantity)
        {
            return Ok(());
        }
        let matching_identity = if decision.side == TargetSide::Flat {
            decision.is_owned_limit_exit()
        } else {
            decision.lifecycle.as_ref().is_some_and(|candidate| {
                candidate.candidate_id == owned.candidate_id
                    && candidate.kind == owned.kind
                    && candidate.exit_basis == owned.exit_basis
                    && candidate.side == owned.side
                    && candidate.quantity == owned.quantity
                    && decision.side == owned.side
            })
        };
        if !matching_identity {
            return Ok(());
        }
        let observed_limit = decision.observed_liquidation_limit.or_else(|| {
            if decision.side == TargetSide::Flat {
                decision.preferred_price
            } else {
                decision
                    .lifecycle
                    .as_ref()
                    .filter(|candidate| {
                        candidate.kind != bot_domain::LifecycleKind::SwingLeg
                            || candidate.exit_basis
                                != bot_domain::LifecycleExitBasis::StructuralTransition
                            || decision.preferred_price.is_some()
                    })
                    .map(|candidate| candidate.entry_limit_price)
            }
        });
        let mut changed = false;
        {
            let owned = self
                .state
                .owned_lifecycle
                .as_mut()
                .expect("owned lifecycle was just validated");
            if let Some(limit) = observed_limit
                && limit > owned.peak_executable_bid
            {
                owned.peak_executable_bid = limit;
                changed = true;
            }
            if let Some(proceeds) = decision.observed_liquidation_proceeds
                && proceeds > owned.peak_liquidation_proceeds
            {
                owned.peak_liquidation_proceeds = proceeds;
                changed = true;
            }
            if let Some(notional) = decision.observed_liquidation_notional {
                if owned.origin_liquidation_notional.raw() == 0 {
                    owned.origin_liquidation_notional = notional;
                    changed = true;
                }
                if notional > owned.peak_liquidation_notional {
                    owned.peak_liquidation_notional = notional;
                    changed = true;
                }
                if notional > owned.origin_liquidation_notional && !owned.owned_leg_has_progressed {
                    owned.owned_leg_has_progressed = true;
                    changed = true;
                }
            }
        }
        if changed {
            self.persist_lifecycle()?;
        }
        Ok(())
    }

    pub fn apply_decision(
        &mut self,
        decision: &TargetDecision,
        lease_path: &Path,
    ) -> Result<Vec<OwnerEvent>, OwnerError> {
        if decision.version <= self.state.last_decision_version {
            return Ok(Vec::new());
        }
        self.state.last_decision_version = decision.version;
        if !self.state.enabled {
            return self.cleanup(lease_path);
        }
        if self.state.ambiguity != Ambiguity::None {
            match self.resolve_ambiguity() {
                Ok(true) if decision.side != TargetSide::Flat => {
                    return Ok(vec![OwnerEvent::Reconciled]);
                }
                Ok(false) => {
                    // Flat is still a mutation intent when account exposure
                    // exists.  In particular, an accepted fully-filled close
                    // can precede the separately paginated position update.
                    // Never submit another close while that create identity
                    // remains unresolved.
                    return Ok(vec![OwnerEvent::AmbiguousBlocked]);
                }
                Ok(_) => {}
                Err(error) => {
                    return Ok(vec![OwnerEvent::Fault(format!(
                        "ambiguity reconciliation failed: {error}"
                    ))]);
                }
            }
        }
        self.persist_observed_liquidation(decision)?;
        if decision.side == TargetSide::Flat {
            if self.filled_entry_awaiting_position() {
                return Ok(vec![OwnerEvent::Reconciled]);
            }
            if decision.is_owned_limit_exit() {
                return Ok(self.reduce_owned_at_limit(decision));
            }
            if self.state.position.is_flat()
                && self
                    .state
                    .owned_orders
                    .iter()
                    .all(|order| order.remaining_quantity.is_zero())
                && self.state.ambiguity == Ambiguity::None
                && !self.state.unowned_position_conflict
                && self.pending_create_ids.is_empty()
                && self.state.pending_cancel_exchange_order_ids.is_empty()
            {
                self.clear_lifecycle_if_confirmed_flat()?;
                self.state.runtime = RuntimeState::TradingOn;
                return Ok(Vec::new());
            }
            return self.cleanup_while_enabled(lease_path);
        }
        let Some(candidate) = decision.lifecycle.as_ref() else {
            return Ok(vec![OwnerEvent::Fault(
                "non-Flat target has no typed lifecycle candidate".to_owned(),
            )]);
        };
        let structural_transition = candidate.kind == bot_domain::LifecycleKind::SwingLeg
            && candidate.exit_basis == bot_domain::LifecycleExitBasis::StructuralTransition;
        let structural_hold = structural_transition && decision.preferred_price.is_none();
        if candidate.side != decision.side
            || Some(candidate.quantity) != decision.requested_quantity
            || (!structural_hold
                && (!decision.is_economically_positive()
                    || candidate.expected_net != decision.expected_net))
        {
            return Ok(vec![OwnerEvent::Fault(
                "target lifecycle/economic identity is inconsistent".to_owned(),
            )]);
        }
        if self.filled_entry_awaiting_position() {
            // The create response and order endpoint can report an exact fill
            // before the separately fetched position endpoint accounts for
            // it. The filled buy is already owned exposure. Never interpret
            // the temporary zero position as capacity for another increase.
            return Ok(vec![OwnerEvent::Reconciled]);
        }
        if self.state.account_conflict() {
            match self.gateway.reconcile(&self.bot_id, &self.ticker) {
                Ok(view) => self.resolve_ambiguity_from_view(view)?,
                Err(error) => {
                    self.state.runtime = RuntimeState::Faulted;
                    return Ok(vec![OwnerEvent::Fault(format!(
                        "account disagreement reconciliation failed: {error}"
                    ))]);
                }
            };
            if self.state.account_conflict() {
                self.state.runtime = RuntimeState::Faulted;
                return Ok(vec![OwnerEvent::Fault(
                    "account reconciliation disagrees with owned exposure; new exposure is blocked"
                        .to_owned(),
                )]);
            }
            self.state.runtime = RuntimeState::TradingOn;
            return Ok(vec![OwnerEvent::Reconciled]);
        }
        if let Some(event) = self.rate_limit_wait_event() {
            return Ok(vec![event]);
        }
        let desired = decision
            .side
            .outcome()
            .ok_or_else(|| OwnerError::Transition("non-flat target has no outcome".to_owned()))?;
        if self.state.owned_orders.iter().any(|order| {
            order.action == OrderAction::Buy
                && order.outcome != desired
                && !order.remaining_quantity.is_zero()
        }) {
            let mut events = self.reduce_current(desired.opposite());
            if self.state.owned_orders.iter().any(|order| {
                order.action == OrderAction::Buy && !order.remaining_quantity.is_zero()
            }) {
                events.push(OwnerEvent::WaitingForFlat);
            }
            return Ok(events);
        }
        if self.state.owned_orders.iter().any(|order| {
            order.action == OrderAction::Buy
                && order.outcome == desired
                && !order.remaining_quantity.is_zero()
        }) {
            let same_intent_is_still_current =
                self.state.owned_orders.iter().all(|order| {
                    order.action != OrderAction::Buy
                        || order.outcome != desired
                        || order.remaining_quantity.is_zero()
                        || (order.price == candidate.entry_limit_price
                            && order.requested_quantity == candidate.quantity)
                }) && self.state.owned_lifecycle.as_ref().is_some_and(|owned| {
                    owned.candidate_id == candidate.candidate_id
                        && owned.kind == candidate.kind
                        && owned.exit_basis == candidate.exit_basis
                });
            if same_intent_is_still_current {
                return Ok(vec![OwnerEvent::Reconciled]);
            }
            // A partially filled order may coexist with a same-side position.
            // Cancel only its stale unfilled remainder here. The filled
            // position retains its lifecycle and is evaluated independently
            // by the next decision.
            let mut events = self.cancel_increasing_orders(desired);
            if self.state.owned_orders.iter().any(|order| {
                order.action == OrderAction::Buy && !order.remaining_quantity.is_zero()
            }) {
                events.push(OwnerEvent::WaitingForFlat);
            }
            return Ok(events);
        }
        if let Some(current) = self.state.position.side().outcome() {
            if current != desired {
                let mut events = self.reduce_current(current);
                if !self.state.position.is_flat() {
                    events.push(OwnerEvent::WaitingForFlat);
                    return Ok(events);
                }
                self.state.runtime = RuntimeState::TradingOn;
                events.push(OwnerEvent::Reconciled);
                return Ok(events);
            }
        }
        if self.state.position.quantity(desired).raw() > 0 {
            if let Some(owned) = self.state.owned_lifecycle.as_ref() {
                if owned.candidate_id != candidate.candidate_id
                    || owned.kind != candidate.kind
                    || owned.exit_basis != candidate.exit_basis
                    || owned.structural_identity != candidate.structural_identity
                {
                    // A same-side target is still a lifecycle transition. Reduce
                    // the old exposure and require a fresh post-Flat decision;
                    // never relabel residual CatchUp risk as Settle (or vice
                    // versa) merely because the outcome side did not change.
                    let mut events = self.reduce_current(desired);
                    if !self.state.position.is_flat() {
                        events.push(OwnerEvent::WaitingForFlat);
                        return Ok(events);
                    }
                    self.state.runtime = RuntimeState::TradingOn;
                    events.push(OwnerEvent::Reconciled);
                    return Ok(events);
                }
                if owned.side != decision.side || owned.quantity != candidate.quantity {
                    return Ok(vec![OwnerEvent::Fault(
                        "same lifecycle hold disagrees with immutable owned side or quantity"
                            .to_owned(),
                    )]);
                }
                if structural_hold
                    && self.state.owned_orders.iter().any(|order| {
                        order.outcome == desired
                            && order.action == OrderAction::Sell
                            && !order.remaining_quantity.is_zero()
                    })
                {
                    // Structural Hold owns no static resale target. This also
                    // migrates a position safely if an older controller left
                    // a GTC take-profit behind across process restart.
                    return Ok(self.cancel_resting_reductions(desired));
                }
                return Ok(vec![OwnerEvent::Reconciled]);
            }
            self.state.owned_lifecycle = Some(OwnedLifecycle::from(candidate));
            self.persist_lifecycle()?;
            return Ok(vec![OwnerEvent::Reconciled]);
        }
        let Some(preferred_price) = decision.preferred_price else {
            return Ok(vec![OwnerEvent::Fault(
                "target has no executable price".to_owned(),
            )]);
        };
        let Some(price) = self.snap_price(preferred_price, PriceDirection::Buy) else {
            return Ok(vec![OwnerEvent::Fault(
                "target price is outside the active market price ranges".to_owned(),
            )]);
        };
        let taker_fee = kalshi_runtime::estimate_taker_fee(price, candidate.quantity, self.fees);
        let maker_fee =
            kalshi_runtime::estimate_taker_fee(price, candidate.quantity, self.maker_fees);
        let structural_ioc = structural_transition;
        let entry_fee_schedule = match candidate.entry_time_in_force {
            EntryTimeInForce::ImmediateOrCancel if structural_ioc => self.fees,
            EntryTimeInForce::ImmediateOrCancel if candidate.entry_fee == taker_fee => self.fees,
            EntryTimeInForce::ImmediateOrCancel => {
                return Ok(vec![OwnerEvent::Fault(
                    "IOC entry economics do not match authoritative taker metadata".to_owned(),
                )]);
            }
            EntryTimeInForce::GoodTillCanceled if candidate.entry_fee == maker_fee => {
                self.maker_fees
            }
            EntryTimeInForce::GoodTillCanceled if candidate.entry_fee == taker_fee => self.fees,
            EntryTimeInForce::GoodTillCanceled => {
                return Ok(vec![OwnerEvent::Fault(
                    "selected entry fee no longer matches authoritative maker or taker metadata"
                        .to_owned(),
                )]);
            }
        };
        let selected_quantity = if structural_ioc {
            let step = self.quantity_step.raw();
            // The selected runtime already walked the displayed acquisition
            // ladder and persisted its per-level notional, fee, and whole-cent
            // rounding. Repricing every unit at the worst wire limit here
            // invents a second, more conservative order and can reject an
            // acquisition whose actual displayed ladder is affordable.
            let exact_selected_debit = candidate.entry_notional
                + candidate.entry_fee
                + candidate.entry_balance_rounding_cost;
            if candidate.structural_identity.is_none()
                || candidate.entry_time_in_force != EntryTimeInForce::ImmediateOrCancel
                || decision.requested_quantity != Some(candidate.quantity)
                || candidate.quantity.is_zero()
                || step <= 0
                || candidate.quantity.raw().rem_euclid(step) != 0
                || candidate.quantity > self.max_quantity
                || price != candidate.entry_limit_price
                || candidate.entry_average_price > price
                || candidate.entry_notional > notional(price, candidate.quantity)
                || candidate.deadline_ms != 0
                || !candidate.uncertainty_cost.is_zero()
                || !candidate.economic_margin_cost.is_zero()
                || exact_selected_debit.raw() <= 0
                || exact_selected_debit > self.available_balance
            {
                return Ok(vec![OwnerEvent::Fault(
                    "structural IOC identity, grid, balance, or exact ladder economics are inconsistent"
                        .to_owned(),
                )]);
            }
            candidate.quantity
        } else {
            let executable_cap = decision
                .requested_quantity
                .map_or(self.max_quantity, |quantity| {
                    quantity.min(self.max_quantity)
                });
            let sizing = size_for_calibration(
                decision.requested_funds,
                self.available_balance,
                price,
                self.quantity_step,
                executable_cap,
                entry_fee_schedule,
                self.quantity_rounding,
            );
            if sizing.quantity.is_zero() {
                return Ok(vec![OwnerEvent::Fault(format!(
                    "selected-side calibration is not executable: target={}, available={}, minimum debit={}",
                    sizing.target_allocation,
                    self.available_balance,
                    sizing
                        .minimum_executable_debit
                        .map_or_else(|| "unknown".to_owned(), bot_domain::MoneyMicros::to_decimal)
                ))]);
            }
            if sizing.quantity != candidate.quantity || price != candidate.entry_limit_price {
                return Ok(vec![OwnerEvent::Fault(
                    "live owner sizing no longer matches the selected economic candidate"
                        .to_owned(),
                )]);
            }
            sizing.quantity
        };
        self.sequence = self.sequence.saturating_add(1);
        let client = ClientOrderId::new(
            &self.bot_id,
            &self.process_nonce,
            stable_hash(&self.ticker),
            self.sequence,
        );
        self.record_pending_create(&client.value)?;
        self.state.owned_lifecycle = Some(OwnedLifecycle::from(candidate));
        match self.gateway.create(CreateRequest {
            client_order_id: client.value.clone(),
            ticker: self.ticker.clone(),
            outcome: desired,
            action: OrderAction::Buy,
            price,
            quantity: selected_quantity,
            time_in_force: venue_time_in_force(candidate.entry_time_in_force),
            reduce_only: false,
        }) {
            MutationResult::Accepted {
                exchange_order_id,
                filled,
                remaining,
            } => {
                self.reset_rate_limit_backoff();
                if remaining.is_zero()
                    && !filled.is_zero()
                    && filled < selected_quantity
                    && let Some(owned) = self.state.owned_lifecycle.as_mut()
                {
                    let filled_fee =
                        kalshi_runtime::estimate_taker_fee(price, filled, entry_fee_schedule);
                    let filled_notional = notional(price, filled);
                    let filled_debit = entry_debit(filled_notional, filled_fee);
                    owned.quantity = filled;
                    owned.entry_average_price = price;
                    owned.entry_notional = filled_notional;
                    owned.entry_fee = filled_fee;
                    owned.entry_rebate = bot_domain::MoneyMicros::ZERO;
                    owned.entry_balance_rounding_cost = bot_domain::MoneyMicros::from_raw(
                        filled_debit
                            .raw()
                            .saturating_sub(filled_notional.raw())
                            .saturating_sub(filled_fee.raw()),
                    );
                    owned.entry_debit = filled_debit;
                    owned.peak_executable_bid = PriceMicros::ZERO;
                    owned.peak_liquidation_proceeds = bot_domain::MoneyMicros::ZERO;
                    owned.origin_liquidation_notional = bot_domain::MoneyMicros::ZERO;
                    owned.peak_liquidation_notional = bot_domain::MoneyMicros::ZERO;
                    owned.owned_leg_has_progressed = false;
                }
                let exchange_order_id_for_ledger = exchange_order_id.clone();
                self.state.owned_orders.push(OwnedOrder {
                    bot_id: self.bot_id.clone(),
                    client_order_id: client.value.clone(),
                    exchange_order_id,
                    market_ticker: self.ticker.clone(),
                    outcome: desired,
                    action: OrderAction::Buy,
                    price,
                    requested_quantity: selected_quantity,
                    filled_quantity: filled,
                    remaining_quantity: remaining,
                    status: terminal_order_status(filled, remaining, selected_quantity),
                    ambiguity: Ambiguity::None,
                    intent_version: decision.version,
                });
                if let Err(error) = self
                    .persist_acknowledged(&client.value, exchange_order_id_for_ledger.as_deref())
                {
                    self.state.runtime = RuntimeState::Faulted;
                    return Ok(vec![OwnerEvent::Fault(error.to_string())]);
                }
                // A successful create response with an exchange order id and
                // exact filled/remaining quantities is definitive mutation
                // truth.  Keep the write-ahead id pending on disk until a
                // later durable owner transition so an immediate process
                // restart still reconciles it, but stop classifying it as an
                // unknown mutation in this process.  Normal exchange-view
                // merging retains the local order until REST or the private
                // stream supplies affirmative visibility.
                if !self.selected_profile {
                    self.acknowledge_pending_create_in_memory(&client.value);
                }
                Ok(vec![OwnerEvent::Created(client.value)])
            }
            MutationResult::DefinitiveRejected { code } => {
                self.reset_rate_limit_backoff();
                self.clear_pending_create(&client.value)?;
                if self.state.position.is_flat()
                    && !self
                        .state
                        .owned_orders
                        .iter()
                        .any(|order| !order.remaining_quantity.is_zero())
                {
                    self.state.owned_lifecycle = None;
                    self.persist_lifecycle()?;
                }
                Ok(vec![OwnerEvent::SubmissionRejected {
                    action: OrderAction::Buy,
                    code,
                }])
            }
            MutationResult::Conflict { code } => {
                self.reset_rate_limit_backoff();
                self.state.runtime = RuntimeState::Faulted;
                match self.resolve_ambiguity() {
                    Ok(true) => Ok(vec![OwnerEvent::Reconciled]),
                    Ok(false) | Err(_) => Ok(vec![OwnerEvent::Fault(format!(
                        "order conflict: {code}; reconciliation remains required"
                    ))]),
                }
            }
            MutationResult::Ambiguous { operation } => {
                self.state.runtime = RuntimeState::Faulted;
                Ok(vec![OwnerEvent::Fault(format!(
                    "ambiguous {operation}; reconciliation required"
                ))])
            }
            MutationResult::RateLimited { code } => {
                self.clear_pending_create(&client.value)?;
                if self.state.position.is_flat()
                    && !self
                        .state
                        .owned_orders
                        .iter()
                        .any(|order| !order.remaining_quantity.is_zero())
                {
                    self.state.owned_lifecycle = None;
                    self.persist_lifecycle()?;
                }
                Ok(vec![self.register_rate_limit(code)])
            }
        }
    }

    fn resolve_ambiguity(&mut self) -> Result<bool, OwnerError> {
        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(OwnerError::Transition)?;
        self.resolve_ambiguity_from_view(view)
    }

    fn resolve_ambiguity_from_view(&mut self, mut view: ExchangeView) -> Result<bool, OwnerError> {
        self.normalize_exchange_view_order_intents(&mut view);
        let mut pending_create_ids = self.pending_create_ids.clone();
        pending_create_ids.retain(|client_id| {
            // A resolved order/fill identity plus a conflict-free account
            // view proves the mutation and its resulting position, whether
            // the IOC flattened the account or only reduced one executable
            // prefix. Requiring global Flat here deadlocked every legitimate
            // partial structural exit. Conversely, an order response alone is
            // insufficient: keep the write-ahead identity until the private
            // reconciliation actually observes its client id.
            view.unowned_position_conflict
                || (!view
                    .owned_orders
                    .iter()
                    .any(|order| &order.client_order_id == client_id)
                    && !view
                        .resolved_client_order_ids
                        .iter()
                        .any(|resolved_id| resolved_id == client_id))
        });
        let mut pending_cancel_ids = self.state.pending_cancel_exchange_order_ids.clone();
        if view.open_orders_complete {
            pending_cancel_ids.retain(|exchange| {
                view.owned_orders.iter().any(|order| {
                    order.exchange_order_id.as_ref() == Some(exchange)
                        && !order.remaining_quantity.is_zero()
                })
            });
        }
        let locally_acknowledged_but_not_visible: Vec<_> = self
            .state
            .owned_orders
            .iter()
            .filter(|order| {
                pending_create_ids
                    .iter()
                    .any(|pending| pending == &order.client_order_id)
            })
            .cloned()
            .collect();
        self.persist_pending_sets(&pending_create_ids, &pending_cancel_ids)?;
        self.pending_create_ids = pending_create_ids;
        self.state.pending_cancel_exchange_order_ids = pending_cancel_ids;
        self.sync_ambiguity_state();
        self.apply_exchange_view(view);
        for order in locally_acknowledged_but_not_visible {
            if !self
                .state
                .owned_orders
                .iter()
                .any(|known| known.client_order_id == order.client_order_id)
            {
                self.state.owned_orders.push(order);
            }
        }
        self.clear_lifecycle_if_confirmed_flat()?;
        Ok(self.state.ambiguity == Ambiguity::None)
    }

    fn clear_lifecycle_if_confirmed_flat(&mut self) -> Result<(), OwnerError> {
        if self.state.position.is_flat()
            && self.pending_create_ids.is_empty()
            && self.state.pending_cancel_exchange_order_ids.is_empty()
            && !self
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            && !self.filled_entry_awaiting_position()
            && !self.state.unowned_position_conflict
            && self.state.owned_lifecycle.is_some()
        {
            self.state.owned_lifecycle = None;
            self.persist_lifecycle()?;
        }
        Ok(())
    }

    fn filled_entry_awaiting_position(&self) -> bool {
        if !self.state.position.is_flat() {
            return false;
        }
        let Some(lifecycle) = self.state.owned_lifecycle.as_ref() else {
            return false;
        };
        let Some(outcome) = lifecycle.side.outcome() else {
            return false;
        };
        self.state.owned_orders.iter().any(|order| {
            order.action == OrderAction::Buy
                && order.outcome == outcome
                && order.filled_quantity == lifecycle.quantity
                && order.remaining_quantity.is_zero()
                && matches!(
                    order.status,
                    bot_domain::OrderStatus::Filled | bot_domain::OrderStatus::PartiallyFilled
                )
        })
    }

    fn reduce_current(&mut self, outcome: Outcome) -> Vec<OwnerEvent> {
        let mut events = self.cancel_increasing_orders(outcome);
        if !self.state.pending_cancel_exchange_order_ids.is_empty()
            || self
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
        {
            if !events
                .iter()
                .any(|event| matches!(event, OwnerEvent::WaitingForFlat))
            {
                events.push(OwnerEvent::WaitingForFlat);
            }
            return events;
        }
        self.flatten(
            outcome,
            None,
            &mut events,
            false,
            None,
            ExitTimeInForce::ImmediateOrCancel,
        );
        match self.gateway.reconcile(&self.bot_id, &self.ticker) {
            Ok(view) => {
                if let Err(error) = self.resolve_ambiguity_from_view(view) {
                    self.state.runtime = RuntimeState::Faulted;
                    events.push(OwnerEvent::Fault(format!(
                        "reconcile after reversal could not persist ownership: {error}"
                    )));
                }
            }
            Err(error) => {
                self.state.runtime = RuntimeState::Faulted;
                events.push(OwnerEvent::Fault(format!(
                    "reconcile after reversal failed: {error}"
                )));
            }
        }
        events
    }

    fn reduce_owned_at_limit(&mut self, decision: &TargetDecision) -> Vec<OwnerEvent> {
        if self.state.account_conflict() {
            return vec![OwnerEvent::Reconciled];
        }
        let side = self.state.position.side();
        let Some(outcome) = side.outcome() else {
            return Vec::new();
        };
        let position_quantity = self.state.position.quantity(outcome);
        let Some(quantity) = decision.requested_quantity else {
            return vec![OwnerEvent::Fault(
                "owned limit exit has no requested quantity".to_owned(),
            )];
        };
        let Some(price) = decision.preferred_price else {
            return vec![OwnerEvent::Fault(
                "owned limit exit has no price".to_owned(),
            )];
        };
        if quantity.is_zero()
            || quantity > position_quantity
            || self
                .state
                .owned_lifecycle
                .as_ref()
                .is_none_or(|owned| owned.side != side || quantity.raw() > owned.quantity.raw())
        {
            return vec![OwnerEvent::Fault(
                "owned limit exit exceeds the authoritative lifecycle position".to_owned(),
            )];
        }
        if self
            .state
            .owned_orders
            .iter()
            .any(|order| order.action == OrderAction::Buy && !order.remaining_quantity.is_zero())
        {
            return vec![OwnerEvent::WaitingForFlat];
        }
        let requested_time_in_force = decision
            .exit_time_in_force
            .unwrap_or(ExitTimeInForce::GoodTillCanceled);
        let mut events = Vec::new();
        if let Some(existing) = self
            .state
            .owned_orders
            .iter()
            .find(|order| {
                order.outcome == outcome
                    && order.action == OrderAction::Sell
                    && !order.remaining_quantity.is_zero()
            })
            .cloned()
        {
            let same_resting_reduction = requested_time_in_force
                == ExitTimeInForce::GoodTillCanceled
                && existing.price == price
                && existing.requested_quantity == quantity;
            if same_resting_reduction {
                return vec![OwnerEvent::Reconciled];
            }
            if !existing.remaining_quantity.is_zero() {
                let exchange_order_id = match self.record_pending_cancel(&existing) {
                    Ok(exchange_order_id) => exchange_order_id,
                    Err(error) => return vec![OwnerEvent::Fault(error.to_string())],
                };
                match self.gateway.cancel(&existing) {
                    MutationResult::Accepted { .. } => {
                        self.reset_rate_limit_backoff();
                        events.push(OwnerEvent::Cancelled(existing.client_order_id.clone()));
                        // Keep the durable cancel identity ambiguous until a
                        // complete exchange view proves the old reduction is no
                        // longer open. Clearing it here allowed the ordinary
                        // background merge to resurrect the locally known sell
                        // and prevented the structural replacement from being
                        // submitted.
                    }
                    MutationResult::Conflict { .. } | MutationResult::Ambiguous { .. } => {
                        self.state.runtime = RuntimeState::Faulted;
                        return vec![OwnerEvent::AmbiguousBlocked];
                    }
                    MutationResult::DefinitiveRejected { code } => {
                        self.reset_rate_limit_backoff();
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            return vec![OwnerEvent::Fault(error.to_string())];
                        }
                        events.push(OwnerEvent::SubmissionRejected {
                            action: existing.action,
                            code,
                        });
                    }
                    MutationResult::RateLimited { code } => {
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            return vec![OwnerEvent::Fault(error.to_string())];
                        }
                        return vec![self.register_rate_limit(code)];
                    }
                }
                let view = match self.gateway.reconcile(&self.bot_id, &self.ticker) {
                    Ok(view) => view,
                    Err(error) => {
                        self.state.runtime = RuntimeState::Faulted;
                        return vec![OwnerEvent::Fault(format!(
                            "owned reduction replacement reconcile failed: {error}"
                        ))];
                    }
                };
                let cancel_confirmed_absent = view.open_orders_complete
                    && !view.owned_orders.iter().any(|order| {
                        order.client_order_id == existing.client_order_id
                            || order.exchange_order_id.as_deref()
                                == Some(exchange_order_id.as_str())
                    });
                if cancel_confirmed_absent {
                    self.state.owned_orders.retain(|order| {
                        order.client_order_id != existing.client_order_id
                            && order.exchange_order_id.as_deref()
                                != Some(exchange_order_id.as_str())
                    });
                }
                if let Err(error) = self.resolve_ambiguity_from_view(view) {
                    self.state.runtime = RuntimeState::Faulted;
                    return vec![OwnerEvent::Fault(format!(
                        "owned reduction replacement could not persist reconciliation: {error}"
                    ))];
                }
                if self.state.owned_orders.iter().any(|order| {
                    order.outcome == outcome
                        && order.action == OrderAction::Sell
                        && !order.remaining_quantity.is_zero()
                }) {
                    events.push(OwnerEvent::WaitingForFlat);
                    return events;
                }
            }
        }
        let refreshed_position = self.state.position.quantity(outcome);
        let refreshed_lifecycle_quantity = self
            .state
            .owned_lifecycle
            .as_ref()
            .filter(|owned| owned.side == side)
            .map_or(QuantityCenticontracts::ZERO, |owned| owned.quantity);
        let replacement_quantity = quantity
            .min(refreshed_position)
            .min(refreshed_lifecycle_quantity);
        if replacement_quantity.is_zero() {
            events.push(OwnerEvent::Reconciled);
            return events;
        }
        self.flatten(
            outcome,
            Some(replacement_quantity),
            &mut events,
            true,
            Some(price),
            requested_time_in_force,
        );
        events
    }

    fn cancel_resting_reductions(&mut self, outcome: Outcome) -> Vec<OwnerEvent> {
        let reductions = self
            .state
            .owned_orders
            .iter()
            .filter(|order| {
                order.outcome == outcome
                    && order.action == OrderAction::Sell
                    && !order.remaining_quantity.is_zero()
            })
            .cloned()
            .collect::<Vec<_>>();
        if reductions.is_empty() {
            return vec![OwnerEvent::Reconciled];
        }
        let mut attempted = Vec::<(String, String)>::new();
        let mut events = Vec::new();
        for order in reductions {
            let exchange_order_id = match self.record_pending_cancel(&order) {
                Ok(exchange_order_id) => exchange_order_id,
                Err(error) => return vec![OwnerEvent::Fault(error.to_string())],
            };
            attempted.push((order.client_order_id.clone(), exchange_order_id.clone()));
            match self.gateway.cancel(&order) {
                MutationResult::Accepted { .. } => {
                    self.reset_rate_limit_backoff();
                    events.push(OwnerEvent::Cancelled(order.client_order_id));
                }
                MutationResult::Conflict { .. } | MutationResult::Ambiguous { .. } => {
                    self.state.runtime = RuntimeState::Faulted;
                    return vec![OwnerEvent::AmbiguousBlocked];
                }
                MutationResult::DefinitiveRejected { code } => {
                    self.reset_rate_limit_backoff();
                    if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                        return vec![OwnerEvent::Fault(error.to_string())];
                    }
                    events.push(OwnerEvent::SubmissionRejected {
                        action: order.action,
                        code,
                    });
                }
                MutationResult::RateLimited { code } => {
                    if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                        return vec![OwnerEvent::Fault(error.to_string())];
                    }
                    return vec![self.register_rate_limit(code)];
                }
            }
        }
        let view = match self.gateway.reconcile(&self.bot_id, &self.ticker) {
            Ok(view) => view,
            Err(error) => {
                self.state.runtime = RuntimeState::Faulted;
                return vec![OwnerEvent::Fault(format!(
                    "structural hold cancellation reconcile failed: {error}"
                ))];
            }
        };
        if view.open_orders_complete {
            self.state.owned_orders.retain(|known| {
                !attempted.iter().any(|(client_id, exchange_id)| {
                    let absent_from_view = !view.owned_orders.iter().any(|observed| {
                        observed.client_order_id == *client_id
                            || observed.exchange_order_id.as_deref() == Some(exchange_id.as_str())
                    });
                    absent_from_view
                        && (known.client_order_id == *client_id
                            || known.exchange_order_id.as_deref() == Some(exchange_id.as_str()))
                })
            });
        }
        if let Err(error) = self.resolve_ambiguity_from_view(view) {
            self.state.runtime = RuntimeState::Faulted;
            return vec![OwnerEvent::Fault(format!(
                "structural hold cancellation could not persist reconciliation: {error}"
            ))];
        }
        if self.state.owned_orders.iter().any(|order| {
            order.outcome == outcome
                && order.action == OrderAction::Sell
                && !order.remaining_quantity.is_zero()
        }) {
            events.push(OwnerEvent::WaitingForFlat);
            return events;
        }
        events
    }

    fn cancel_increasing_orders(&mut self, outcome: Outcome) -> Vec<OwnerEvent> {
        let mut events = Vec::new();
        for order in self.state.owned_orders.clone() {
            if order.outcome == outcome
                && order.action == OrderAction::Buy
                && !order.remaining_quantity.is_zero()
            {
                let exchange_order_id = match self.record_pending_cancel(&order) {
                    Ok(exchange_order_id) => exchange_order_id,
                    Err(error) => {
                        events.push(OwnerEvent::Fault(error.to_string()));
                        return events;
                    }
                };
                match self.gateway.cancel(&order) {
                    MutationResult::Accepted { .. } => {
                        self.reset_rate_limit_backoff();
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                            return events;
                        }
                        events.push(OwnerEvent::Cancelled(order.client_order_id));
                    }
                    MutationResult::Conflict { .. } | MutationResult::Ambiguous { .. } => {
                        self.state.runtime = RuntimeState::Faulted;
                        events.push(OwnerEvent::AmbiguousBlocked);
                        return events;
                    }
                    MutationResult::DefinitiveRejected { code } => {
                        self.reset_rate_limit_backoff();
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                            return events;
                        }
                        // A definitive cancel rejection says that this cancel
                        // did not mutate the order; it does not prove that the
                        // order still exists. Reconcile the complete open-order
                        // view below before deciding whether another mutation
                        // is blocked.
                        events.push(OwnerEvent::SubmissionRejected {
                            action: order.action,
                            code,
                        });
                    }
                    MutationResult::RateLimited { code } => {
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                            return events;
                        }
                        events.push(self.register_rate_limit(code));
                        return events;
                    }
                }
            }
        }
        if !self.state.pending_cancel_exchange_order_ids.is_empty() {
            return events;
        }
        match self.gateway.reconcile(&self.bot_id, &self.ticker) {
            Ok(view) => {
                if let Err(error) = self.resolve_ambiguity_from_view(view) {
                    self.state.runtime = RuntimeState::Faulted;
                    events.push(OwnerEvent::Fault(format!(
                        "reconcile after reversal cancel could not persist ownership: {error}"
                    )));
                    return events;
                }
            }
            Err(error) => {
                self.state.runtime = RuntimeState::Faulted;
                events.push(OwnerEvent::Fault(format!(
                    "reconcile after reversal cancel failed: {error}"
                )));
                return events;
            }
        }
        if self
            .state
            .owned_orders
            .iter()
            .any(|order| !order.remaining_quantity.is_zero())
        {
            events.push(OwnerEvent::WaitingForFlat);
        }
        events
    }

    fn flatten(
        &mut self,
        outcome: Outcome,
        requested_quantity: Option<QuantityCenticontracts>,
        events: &mut Vec<OwnerEvent>,
        cleanup: bool,
        preferred_price: Option<PriceMicros>,
        time_in_force: ExitTimeInForce,
    ) {
        let position_quantity = self.state.position.quantity(outcome);
        let quantity = requested_quantity.unwrap_or(position_quantity);
        if quantity.is_zero()
            || quantity > position_quantity
            || self.state.owned_orders.iter().any(|order| {
                order.outcome == outcome
                    && order.action == OrderAction::Sell
                    && !order.remaining_quantity.is_zero()
            })
        {
            return;
        }
        let liquidation_price = preferred_price.unwrap_or(match outcome {
            Outcome::Yes => self.liquidation_yes_price,
            Outcome::No => self.liquidation_no_price,
        });
        let Some(price) = self.snap_price(liquidation_price, PriceDirection::Sell) else {
            events.push(OwnerEvent::Fault(
                "flatten price is outside the active market price ranges".to_owned(),
            ));
            return;
        };
        events.push(OwnerEvent::Flattening(outcome, quantity));
        self.sequence = self.sequence.saturating_add(1);
        let client = ClientOrderId::new(
            &self.bot_id,
            &self.process_nonce,
            stable_hash(&self.ticker),
            self.sequence,
        );
        if let Err(error) = self.record_pending_create(&client.value) {
            events.push(OwnerEvent::Fault(error.to_string()));
            return;
        }
        match self.gateway.create(CreateRequest {
            client_order_id: client.value.clone(),
            ticker: self.ticker.clone(),
            outcome,
            action: OrderAction::Sell,
            price,
            quantity,
            time_in_force: venue_exit_time_in_force(time_in_force),
            // The owner already holds the exclusive writer lease, cancels all
            // exposure-increasing orders, and sizes this close from a fresh
            // authoritative position. Kalshi's event-order V2 endpoint has
            // rejected otherwise valid fractional closes when reduce_only is
            // true, so the exact reconciled quantity is the close bound.
            reduce_only: false,
        }) {
            MutationResult::Accepted {
                exchange_order_id,
                filled,
                remaining,
            } => {
                self.reset_rate_limit_backoff();
                let fully_filled_requires_account_confirmation = remaining.is_zero();
                let exchange_order_id_for_ledger = exchange_order_id.clone();
                self.state.owned_orders.push(OwnedOrder {
                    bot_id: self.bot_id.clone(),
                    client_order_id: client.value.clone(),
                    exchange_order_id,
                    market_ticker: self.ticker.clone(),
                    outcome,
                    action: OrderAction::Sell,
                    price,
                    requested_quantity: quantity,
                    filled_quantity: filled,
                    remaining_quantity: remaining,
                    status: terminal_order_status(filled, remaining, quantity),
                    ambiguity: Ambiguity::None,
                    intent_version: self.state.last_decision_version,
                });
                if cleanup {
                    events.push(OwnerEvent::Created(client.value.clone()));
                }
                if let Err(error) = self
                    .persist_acknowledged(&client.value, exchange_order_id_for_ledger.as_deref())
                {
                    self.state.runtime = RuntimeState::Faulted;
                    events.push(OwnerEvent::Fault(error.to_string()));
                } else if !self.selected_profile && !fully_filled_requires_account_confirmation {
                    self.acknowledge_pending_create_in_memory(&client.value);
                }
            }
            MutationResult::DefinitiveRejected { code } => {
                self.reset_rate_limit_backoff();
                if let Err(error) = self.clear_pending_create(&client.value) {
                    events.push(OwnerEvent::Fault(error.to_string()));
                }
                events.push(OwnerEvent::SubmissionRejected {
                    action: OrderAction::Sell,
                    code,
                });
            }
            MutationResult::Conflict { code } => {
                self.reset_rate_limit_backoff();
                self.state.runtime = RuntimeState::Faulted;
                match self.resolve_ambiguity() {
                    Ok(true) => events.push(OwnerEvent::Reconciled),
                    Ok(false) | Err(_) => events.push(OwnerEvent::Fault(format!(
                        "flatten conflict: {code}; reconciliation remains required"
                    ))),
                }
            }
            MutationResult::Ambiguous { operation } => {
                self.state.runtime = RuntimeState::Faulted;
                events.push(OwnerEvent::Fault(format!(
                    "ambiguous {operation}; reconciliation required"
                )));
            }
            MutationResult::RateLimited { code } => {
                if let Err(error) = self.clear_pending_create(&client.value) {
                    events.push(OwnerEvent::Fault(error.to_string()));
                }
                events.push(self.register_rate_limit(code));
            }
        }
    }

    fn rate_limit_wait_event(&self) -> Option<OwnerEvent> {
        let remaining = self
            .mutation_retry_not_before?
            .checked_duration_since(Instant::now())?;
        Some(OwnerEvent::RateLimited {
            code: "local rate-limit backoff".to_owned(),
            retry_after_ms: u64::try_from(remaining.as_millis())
                .unwrap_or(u64::MAX)
                .max(1),
        })
    }

    fn register_rate_limit(&mut self, code: String) -> OwnerEvent {
        let retry_after = self.rate_limit_backoff;
        self.mutation_retry_not_before = Some(Instant::now() + retry_after);
        self.rate_limit_backoff = self
            .rate_limit_backoff
            .saturating_mul(2)
            .min(Duration::from_secs(5));
        OwnerEvent::RateLimited {
            code,
            retry_after_ms: u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX),
        }
    }

    fn reset_rate_limit_backoff(&mut self) {
        self.mutation_retry_not_before = None;
        self.rate_limit_backoff = Duration::from_millis(250);
    }

    fn sync_ambiguity_state(&mut self) {
        self.state.pending_client_order_id = self.pending_create_ids.first().cloned();
        self.state.ambiguity = if !self.pending_create_ids.is_empty() {
            Ambiguity::CreateUnknown
        } else if !self.state.pending_cancel_exchange_order_ids.is_empty() {
            Ambiguity::CancelUnknown
        } else {
            Ambiguity::None
        };
    }

    fn record_pending_create(&mut self, client_order_id: &str) -> Result<(), OwnerError> {
        let mut pending = self.pending_create_ids.clone();
        if !pending.iter().any(|known| known == client_order_id) {
            pending.push(client_order_id.to_owned());
        }
        if self.selected_profile {
            self.write_selected_create_intent(&pending)?;
        } else {
            self.persist_pending_sets(&pending, &self.state.pending_cancel_exchange_order_ids)?;
        }
        self.pending_create_ids = pending;
        self.sync_ambiguity_state();
        Ok(())
    }

    fn clear_pending_create(&mut self, client_order_id: &str) -> Result<(), OwnerError> {
        let mut pending = self.pending_create_ids.clone();
        pending.retain(|known| known != client_order_id);
        if !self.selected_profile {
            self.persist_pending_sets(&pending, &self.state.pending_cancel_exchange_order_ids)?;
        }
        self.pending_create_ids = pending;
        self.sync_ambiguity_state();
        Ok(())
    }

    fn acknowledge_pending_create_in_memory(&mut self, client_order_id: &str) {
        self.pending_create_ids
            .retain(|known| known != client_order_id);
        self.sync_ambiguity_state();
    }

    fn record_pending_cancel(&mut self, order: &OwnedOrder) -> Result<String, OwnerError> {
        let exchange_order_id = order.exchange_order_id.clone().ok_or_else(|| {
            OwnerError::Transition("cancel lacks an exchange order id".to_owned())
        })?;
        let mut pending = self.state.pending_cancel_exchange_order_ids.clone();
        if !pending.iter().any(|known| known == &exchange_order_id) {
            pending.push(exchange_order_id.clone());
        }
        if !self.selected_profile {
            self.persist_pending_sets(&self.pending_create_ids, &pending)?;
        }
        self.state.pending_cancel_exchange_order_ids = pending;
        self.sync_ambiguity_state();
        Ok(exchange_order_id)
    }

    fn clear_pending_cancel(&mut self, exchange_order_id: &str) -> Result<(), OwnerError> {
        let mut pending = self.state.pending_cancel_exchange_order_ids.clone();
        pending.retain(|known| known != exchange_order_id);
        if !self.selected_profile {
            self.persist_pending_sets(&self.pending_create_ids, &pending)?;
        }
        self.state.pending_cancel_exchange_order_ids = pending;
        self.sync_ambiguity_state();
        Ok(())
    }

    fn persist_pending_sets(
        &self,
        pending_client_order_ids: &[String],
        pending_cancel_exchange_order_ids: &[String],
    ) -> Result<(), OwnerError> {
        if self.selected_profile {
            return Ok(());
        }
        let mut ledger = self.read_ownership_ledger()?;
        let recovery_ticker = ledger
            .market_ticker
            .clone()
            .unwrap_or_else(|| self.ticker.clone());
        for client_order_id in pending_client_order_ids {
            if !ledger
                .client_order_ids
                .iter()
                .any(|known| known == client_order_id)
            {
                ledger.client_order_ids.push(client_order_id.clone());
            }
        }
        for exchange_order_id in pending_cancel_exchange_order_ids {
            if !ledger
                .exchange_order_ids
                .iter()
                .any(|known| known == exchange_order_id)
            {
                ledger.exchange_order_ids.push(exchange_order_id.clone());
            }
        }
        ledger.pending_client_order_ids = pending_client_order_ids.to_vec();
        ledger.pending_client_order_id = None;
        ledger.pending_cancel_exchange_order_ids = pending_cancel_exchange_order_ids.to_vec();
        ledger
            .owned_lifecycle
            .clone_from(&self.state.owned_lifecycle);
        ledger.market_ticker = if !pending_client_order_ids.is_empty()
            || !pending_cancel_exchange_order_ids.is_empty()
            || self.state.owned_lifecycle.is_some()
        {
            // An owner can restart before successor discovery while an
            // earlier market still has unresolved mutation identity. Keep the
            // exact market already bound in the ledger; replacing it with the
            // profile's bare series ticker makes authoritative recovery
            // impossible.
            Some(recovery_ticker)
        } else {
            None
        };
        trim_ledger(&mut ledger);
        self.write_ownership_ledger(&ledger)
    }

    fn write_selected_create_intent(
        &self,
        pending_client_order_ids: &[String],
    ) -> Result<(), OwnerError> {
        let Some(path) = &self.create_intent_path else {
            return Err(OwnerError::Transition(
                "selected create intent path is not configured".to_owned(),
            ));
        };
        if !self.persistence_writes_enabled {
            return Err(OwnerError::Transition(
                "selected create intent persistence is disabled".to_owned(),
            ));
        }
        let ledger = CreateIntentLedger {
            schema_version: SELECTED_PERSISTENCE_SCHEMA_VERSION,
            pending_client_order_ids: pending_client_order_ids.to_vec(),
            market_ticker: if pending_client_order_ids.is_empty() {
                None
            } else {
                Some(self.ticker.clone())
            },
        };
        write_json_atomic(
            path,
            &ledger,
            &format!("intent-{}", self.process_nonce),
            true,
        )
        .map_err(|error| OwnerError::Transition(format!("create intent commit failed: {error}")))
    }

    fn selected_continuity_snapshot(&self) -> ContinuitySnapshot {
        let recovery_ticker = self
            .recovery_market_ticker
            .clone()
            .unwrap_or_else(|| self.ticker.clone());
        ContinuitySnapshot {
            schema_version: SELECTED_PERSISTENCE_SCHEMA_VERSION,
            client_order_ids: self.known_client_order_ids.clone(),
            exchange_order_ids: self.known_exchange_order_ids.clone(),
            owned_lifecycle: self.state.owned_lifecycle.clone(),
            market_ticker: if self.state.owned_lifecycle.is_some()
                || !self.pending_create_ids.is_empty()
            {
                Some(recovery_ticker)
            } else {
                None
            },
        }
    }

    fn publish_selected_continuity(&self) {
        if let Some(writer) = &self.continuity_writer {
            writer.publish(self.selected_continuity_snapshot());
        }
    }

    pub fn refresh_continuity_status(&mut self) {
        let Some(writer) = &self.continuity_writer else {
            return;
        };
        let failure = writer.failure();
        self.state.continuity_degraded = failure.is_some();
        self.state.continuity_detail = failure;
    }

    /// Final selected shutdown work is bounded and occurs only after mutation
    /// authority is inactive. An unresolved create remains durable.
    pub fn finish_selected_shutdown(&mut self, timeout: Duration, lease_path: &Path) {
        if !self.selected_profile {
            return;
        }
        if self.selected_persistence_finalized {
            return;
        }
        if self.lease.is_none() {
            match WriterLease::acquire(lease_path, self.bot_id.clone()) {
                Ok(lease) => self.lease = Some(lease),
                Err(error) => {
                    self.state.continuity_degraded = true;
                    self.state.continuity_detail = Some(format!(
                        "clean-shutdown persistence lease unavailable: {error}"
                    ));
                    return;
                }
            }
        }
        self.ensure_selected_continuity_writer();
        self.publish_selected_continuity();
        if let Err(error) = self.write_selected_create_intent(&self.pending_create_ids) {
            self.state.continuity_degraded = true;
            self.state.continuity_detail = Some(error.to_string());
        }
        let mut release_lease = true;
        if let Some(mut writer) = self.continuity_writer.take() {
            if let Err(error) = writer.shutdown(timeout) {
                self.state.continuity_degraded = true;
                self.state.continuity_detail = Some(error);
                self.continuity_writer = Some(writer);
                release_lease = false;
            }
        }
        if release_lease {
            self.lease.take();
            self.selected_persistence_finalized = true;
        }
    }

    fn persist_acknowledged(
        &mut self,
        client_order_id: &str,
        exchange_order_id: Option<&str>,
    ) -> Result<(), OwnerError> {
        if self.selected_profile {
            if !self
                .known_client_order_ids
                .iter()
                .any(|known| known == client_order_id)
            {
                self.known_client_order_ids.push(client_order_id.to_owned());
            }
            if let Some(exchange_order_id) = exchange_order_id
                && !self
                    .known_exchange_order_ids
                    .iter()
                    .any(|known| known == exchange_order_id)
            {
                self.known_exchange_order_ids
                    .push(exchange_order_id.to_owned());
            }
            trim_ids(&mut self.known_client_order_ids);
            trim_ids(&mut self.known_exchange_order_ids);
            self.gateway
                .set_known_exchange_order_ids(&self.known_exchange_order_ids);
            self.publish_selected_continuity();
            self.refresh_continuity_status();
            return Ok(());
        }
        let mut ledger = self.read_ownership_ledger()?;
        if !ledger
            .client_order_ids
            .iter()
            .any(|known| known == client_order_id)
        {
            ledger.client_order_ids.push(client_order_id.to_owned());
        }
        if let Some(exchange_order_id) = exchange_order_id
            && !ledger
                .exchange_order_ids
                .iter()
                .any(|known| known == exchange_order_id)
        {
            ledger.exchange_order_ids.push(exchange_order_id.to_owned());
        }
        ledger
            .pending_client_order_ids
            .clone_from(&self.pending_create_ids);
        ledger.pending_client_order_id = None;
        ledger
            .pending_cancel_exchange_order_ids
            .clone_from(&self.state.pending_cancel_exchange_order_ids);
        ledger
            .owned_lifecycle
            .clone_from(&self.state.owned_lifecycle);
        ledger.market_ticker = Some(self.ticker.clone());
        trim_ledger(&mut ledger);
        self.write_ownership_ledger(&ledger)
    }

    fn read_ownership_ledger(&self) -> Result<OwnershipLedger, OwnerError> {
        let Some(path) = &self.ownership_path else {
            return Ok(OwnershipLedger::default());
        };
        if let Ok(text) = fs::read_to_string(path) {
            serde_json::from_str::<OwnershipLedger>(&text).map_err(|error| {
                OwnerError::Transition(format!("ownership ledger invalid: {error}"))
            })
        } else if path.exists() {
            Err(OwnerError::Transition(
                "ownership ledger could not be read".to_owned(),
            ))
        } else {
            Ok(OwnershipLedger::default())
        }
    }

    fn persist_lifecycle(&self) -> Result<(), OwnerError> {
        if self.selected_profile {
            self.publish_selected_continuity();
            return Ok(());
        }
        let mut ledger = self.read_ownership_ledger()?;
        let recovery_ticker = ledger
            .market_ticker
            .clone()
            .unwrap_or_else(|| self.ticker.clone());
        ledger
            .owned_lifecycle
            .clone_from(&self.state.owned_lifecycle);
        ledger.market_ticker = if self.state.owned_lifecycle.is_some()
            || !self.pending_create_ids.is_empty()
            || !self.state.pending_cancel_exchange_order_ids.is_empty()
        {
            Some(recovery_ticker)
        } else {
            None
        };
        trim_ledger(&mut ledger);
        self.write_ownership_ledger(&ledger)
    }

    fn write_ownership_ledger(&self, ledger: &OwnershipLedger) -> Result<(), OwnerError> {
        let Some(path) = &self.ownership_path else {
            return Ok(());
        };
        let serialized = serde_json::to_vec_pretty(&ledger).map_err(|error| {
            OwnerError::Transition(format!("ownership ledger encode failed: {error}"))
        })?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                OwnerError::Transition(format!("ownership ledger directory: {error}"))
            })?;
        }
        let temporary = path.with_extension(format!("tmp-{}", self.process_nonce));
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| OwnerError::Transition(format!("ownership ledger open: {error}")))?;
        file.write_all(&serialized)
            .and_then(|()| file.sync_all())
            .map_err(|error| OwnerError::Transition(format!("ownership ledger write: {error}")))?;
        fs::rename(&temporary, path)
            .map_err(|error| OwnerError::Transition(format!("ownership ledger replace: {error}")))
    }

    fn snap_price(&self, desired: PriceMicros, direction: PriceDirection) -> Option<PriceMicros> {
        self.price_ranges.as_ref().map_or(Some(desired), |ranges| {
            ranges.snap_price(desired, direction)
        })
    }

    pub fn cleanup(&mut self, lease_path: &Path) -> Result<Vec<OwnerEvent>, OwnerError> {
        self.cleanup_with_mode(lease_path, false)
    }

    fn cleanup_while_enabled(&mut self, lease_path: &Path) -> Result<Vec<OwnerEvent>, OwnerError> {
        self.cleanup_with_mode(lease_path, true)
    }

    fn cleanup_with_mode(
        &mut self,
        lease_path: &Path,
        retain_on: bool,
    ) -> Result<Vec<OwnerEvent>, OwnerError> {
        let mut events = Vec::new();
        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(|error| OwnerError::Transition(format!("reconcile failed: {error}")))?;
        if self.state.ambiguity == Ambiguity::None {
            // Accepted creates are authoritative before Kalshi's account REST
            // views are necessarily read-after-write consistent.  Preserve a
            // locally acknowledged order until the exchange supplies
            // affirmative order/fill evidence, including during immediate
            // shutdown cleanup.
            self.sync_exchange_view(view);
        } else {
            self.resolve_ambiguity_from_view(view)?;
            if !self.state.pending_cancel_exchange_order_ids.is_empty() {
                let retryable_cancel_is_visible = self
                    .state
                    .owned_orders
                    .iter()
                    .filter_map(|order| order.exchange_order_id.as_ref().map(|id| (order, id)))
                    .any(|(order, exchange_order_id)| {
                        !order.remaining_quantity.is_zero()
                            && self
                                .state
                                .pending_cancel_exchange_order_ids
                                .iter()
                                .any(|pending| pending == exchange_order_id)
                    });
                if !retryable_cancel_is_visible {
                    self.state.enabled = retain_on && self.lease.is_some();
                    self.state.runtime = if self.state.enabled {
                        RuntimeState::Stopping
                    } else {
                        RuntimeState::StoppedWithPosition
                    };
                    events.push(OwnerEvent::AmbiguousBlocked);
                    return Ok(events);
                }
            }
        }
        let has_known_residual = !self.state.position.is_flat()
            || self
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            || self.filled_entry_awaiting_position();
        let has_unresolved_create = !self.pending_create_ids.is_empty();
        let has_residual =
            has_known_residual || has_unresolved_create || self.state.account_conflict();
        if has_residual && self.lease.is_none() {
            match WriterLease::acquire(lease_path, self.bot_id.clone()) {
                Ok(lease) => {
                    self.lease = Some(lease);
                    self.ensure_selected_continuity_writer();
                }
                Err(LeaseError::Unavailable { owner }) => {
                    self.state.enabled = false;
                    self.state.runtime = RuntimeState::StoppedWithPosition;
                    events.push(OwnerEvent::LeaseUnavailable(owner));
                    return Ok(events);
                }
                Err(error) => return Err(error.into()),
            }
        }
        if has_unresolved_create {
            // An unresolved create can represent live exposure that has not
            // reached REST yet. Never issue another cancel/close/create while
            // that write-ahead identity remains unclassified; doing so can
            // accumulate ambiguous mutations at a closed-market boundary.
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            events.push(OwnerEvent::AmbiguousBlocked);
            return Ok(events);
        }
        if !has_known_residual {
            self.clear_lifecycle_if_confirmed_flat()?;
            self.state.enabled = retain_on
                && self.lease.is_some()
                && !self.state.account_conflict()
                && !has_unresolved_create;
            self.state.runtime = if self.state.enabled {
                RuntimeState::TradingOn
            } else if self.state.account_conflict() || has_unresolved_create {
                RuntimeState::StoppedWithPosition
            } else {
                RuntimeState::ReadyOff
            };
            if self.state.account_conflict() {
                events.push(OwnerEvent::Fault(
                    "unowned account exposure remains; owned state is flat".to_owned(),
                ));
            } else if has_unresolved_create {
                events.push(OwnerEvent::AmbiguousBlocked);
            } else {
                if !retain_on {
                    self.finish_selected_shutdown(Duration::from_millis(250), lease_path);
                }
                events.push(OwnerEvent::Flat);
            }
            return Ok(events);
        }
        if let Some(event) = self.rate_limit_wait_event() {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            events.push(event);
            return Ok(events);
        }
        let mut cancel_phase_complete = true;
        for order in self.state.owned_orders.clone() {
            if !order.remaining_quantity.is_zero() {
                let exchange_order_id = match self.record_pending_cancel(&order) {
                    Ok(exchange_order_id) => exchange_order_id,
                    Err(error) => {
                        events.push(OwnerEvent::Fault(error.to_string()));
                        cancel_phase_complete = false;
                        break;
                    }
                };
                match self.gateway.cancel(&order) {
                    MutationResult::Accepted { .. } => {
                        self.reset_rate_limit_backoff();
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                            cancel_phase_complete = false;
                            break;
                        }
                        events.push(OwnerEvent::Cancelled(order.client_order_id));
                    }
                    MutationResult::Conflict { .. } | MutationResult::Ambiguous { .. } => {
                        self.state.runtime = RuntimeState::Faulted;
                        events.push(OwnerEvent::AmbiguousBlocked);
                        break;
                    }
                    MutationResult::DefinitiveRejected { code } => {
                        self.reset_rate_limit_backoff();
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                            cancel_phase_complete = false;
                            break;
                        }
                        events.push(OwnerEvent::SubmissionRejected {
                            action: order.action,
                            code,
                        });
                    }
                    MutationResult::RateLimited { code } => {
                        if let Err(error) = self.clear_pending_cancel(&exchange_order_id) {
                            events.push(OwnerEvent::Fault(error.to_string()));
                        }
                        events.push(self.register_rate_limit(code));
                        cancel_phase_complete = false;
                        break;
                    }
                }
            }
        }
        if !self.state.pending_cancel_exchange_order_ids.is_empty() {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            return Ok(events);
        }
        if !cancel_phase_complete {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            return Ok(events);
        }
        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(|error| {
                OwnerError::Transition(format!("reconcile after cancel failed: {error}"))
            })?;
        self.resolve_ambiguity_from_view(view)?;
        if self
            .state
            .owned_orders
            .iter()
            .any(|order| !order.remaining_quantity.is_zero())
        {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            events.push(OwnerEvent::WaitingForFlat);
            return Ok(events);
        }
        self.flatten(
            Outcome::Yes,
            None,
            &mut events,
            true,
            None,
            ExitTimeInForce::ImmediateOrCancel,
        );
        self.flatten(
            Outcome::No,
            None,
            &mut events,
            true,
            None,
            ExitTimeInForce::ImmediateOrCancel,
        );
        let view = self
            .gateway
            .reconcile(&self.bot_id, &self.ticker)
            .map_err(|error| {
                OwnerError::Transition(format!("reconcile after flatten failed: {error}"))
            })?;
        self.resolve_ambiguity_from_view(view)?;
        if self.state.ambiguity != Ambiguity::None {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            events.push(OwnerEvent::AmbiguousBlocked);
            return Ok(events);
        }
        if self.state.position.is_flat()
            && self.state.ambiguity == Ambiguity::None
            && !self
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            && !self.filled_entry_awaiting_position()
            && !self.state.unowned_position_conflict
        {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::TradingOn
            } else {
                RuntimeState::ReadyOff
            };
            if !retain_on {
                self.finish_selected_shutdown(Duration::from_millis(250), lease_path);
            }
            events.push(OwnerEvent::Flat);
        } else {
            self.state.enabled = retain_on && self.lease.is_some();
            self.state.runtime = if self.state.enabled {
                RuntimeState::Stopping
            } else {
                RuntimeState::StoppedWithPosition
            };
            if self.state.unowned_position_conflict {
                events.push(OwnerEvent::Fault(
                    "unowned account exposure remains after owned cleanup".to_owned(),
                ));
            } else if self.filled_entry_awaiting_position() {
                events.push(OwnerEvent::WaitingForFlat);
            }
        }
        if !retain_on {
            self.state.enabled = false;
        }
        Ok(events)
    }

    fn normalize_exchange_view_order_intents(&self, view: &mut ExchangeView) {
        for incoming in &mut view.owned_orders {
            if let Some(current) = self.state.owned_orders.iter().find(|current| {
                current.client_order_id == incoming.client_order_id
                    || (current.exchange_order_id.is_some()
                        && current.exchange_order_id == incoming.exchange_order_id)
            }) {
                incoming.outcome = current.outcome;
                incoming.action = current.action;
                incoming.price = current.price;
                incoming.requested_quantity = current.requested_quantity;
                incoming.intent_version = current.intent_version;
                continue;
            }
            let Some(lifecycle) = self.state.owned_lifecycle.as_ref() else {
                continue;
            };
            let Some(lifecycle_outcome) = lifecycle.side.outcome() else {
                continue;
            };
            let exposure_side = match (incoming.outcome, incoming.action) {
                (Outcome::Yes, OrderAction::Buy) | (Outcome::No, OrderAction::Sell) => {
                    TargetSide::Yes
                }
                (Outcome::No, OrderAction::Buy) | (Outcome::Yes, OrderAction::Sell) => {
                    TargetSide::No
                }
            };
            let intended_action = if exposure_side == lifecycle.side {
                OrderAction::Buy
            } else {
                OrderAction::Sell
            };
            if incoming.outcome != lifecycle_outcome {
                let Some(complement) = incoming.price.complement() else {
                    continue;
                };
                incoming.price = complement;
            }
            incoming.outcome = lifecycle_outcome;
            incoming.action = intended_action;
        }
    }

    fn apply_exchange_view(&mut self, mut view: ExchangeView) {
        self.normalize_exchange_view_order_intents(&mut view);
        self.state.position = view.clone().into();
        self.state.owned_orders = view.owned_orders;
        self.state.unowned_position_conflict = view.unowned_position_conflict;
        self.state.last_fill = view.last_fill;
        if let Some(balance) = view.available_balance {
            self.available_balance = balance;
        }
    }

    pub fn sync_exchange_view(&mut self, mut view: ExchangeView) {
        self.normalize_exchange_view_order_intents(&mut view);
        if self.lease.is_none()
            && !self.state.enabled
            && self.state.ambiguity == Ambiguity::None
            && self.state.position.is_flat()
            && self.state.owned_orders.is_empty()
        {
            self.apply_exchange_view(view);
            return;
        }

        let current_orders = self.state.owned_orders.clone();
        let has_new_fill = view.last_fill.is_some() && view.last_fill != self.state.last_fill;
        let has_affirmative_order_evidence = current_orders.iter().any(|current| {
            view.owned_orders.iter().any(|incoming| {
                incoming.client_order_id == current.client_order_id
                    || (current.exchange_order_id.is_some()
                        && incoming.exchange_order_id == current.exchange_order_id)
            }) || view
                .resolved_client_order_ids
                .iter()
                .any(|resolved| resolved == &current.client_order_id)
        });
        let may_reduce_known_exposure = has_new_fill || has_affirmative_order_evidence;

        let mut merged_orders = view.owned_orders.clone();
        for current in current_orders {
            let visible = merged_orders.iter().any(|incoming| {
                incoming.client_order_id == current.client_order_id
                    || (current.exchange_order_id.is_some()
                        && incoming.exchange_order_id == current.exchange_order_id)
            });
            let affirmatively_resolved = view
                .resolved_client_order_ids
                .iter()
                .any(|resolved| resolved == &current.client_order_id);
            if !visible && !affirmatively_resolved {
                merged_orders.push(current);
            }
        }
        self.state.owned_orders = merged_orders;
        let incoming_position = PositionState::from(view.clone());
        if may_reduce_known_exposure
            || (self.state.position.is_flat() && incoming_position.is_flat())
        {
            self.state.position = incoming_position;
        }
        if view.unowned_position_conflict {
            self.state.unowned_position_conflict = true;
        } else if may_reduce_known_exposure {
            self.state.unowned_position_conflict = false;
        }
        if let Some(balance) = view.available_balance {
            self.available_balance = balance;
        }
        if view.last_fill.is_some() {
            self.state.last_fill = view.last_fill;
        }
    }

    /// Replace account-owned quantities from a fresh, complete,
    /// generation-qualified authoritative view. This is intentionally narrower
    /// than normal background merging: after private-event loss, the complete REST
    /// view is the new quantity truth. Pending mutation identity and ambiguity remain
    /// owned by the state machine.
    pub fn sync_authoritative_exchange_view(&mut self, view: ExchangeView) {
        let authoritative_position = PositionState::from(view.clone());
        let authoritative_conflict = view.unowned_position_conflict;
        self.apply_exchange_view(view);
        self.state.position = authoritative_position;
        self.state.unowned_position_conflict = authoritative_conflict;
    }

    /// Replace the selected-three modeled entry debit with the exact remaining
    /// basis reconstructed from private fills. This never creates ownership:
    /// the authoritative position and the persisted structural lifecycle must
    /// already agree on side and quantity.
    pub fn sync_authoritative_fill_basis(
        &mut self,
        basis: Option<&OwnedPositionBasis>,
        private_revision: u64,
    ) -> Result<(), OwnerError> {
        let Some(basis) = basis else {
            return Ok(());
        };
        if self.state.unowned_position_conflict
            || self.state.position.side() != basis.side
            || self.state.position.quantity(
                basis
                    .side
                    .outcome()
                    .ok_or_else(|| OwnerError::Transition("fill basis side is Flat".to_owned()))?,
            ) != basis.quantity
        {
            return Ok(());
        }
        let Some(owned) = self.state.owned_lifecycle.as_mut() else {
            return Ok(());
        };
        if owned.kind != bot_domain::LifecycleKind::SwingLeg
            || owned.exit_basis != bot_domain::LifecycleExitBasis::StructuralTransition
            || owned.side != basis.side
            || private_revision < owned.private_revision
        {
            return Ok(());
        }
        let prior_quantity = owned.quantity;
        let quantity_changed = prior_quantity != basis.quantity;
        let quantity_reduced = basis.quantity < prior_quantity;
        let changed = quantity_changed
            || owned.entry_average_price != basis.average_price
            || owned.entry_notional != basis.entry_notional
            || owned.entry_fee != basis.entry_fee
            || owned.entry_rebate != basis.entry_rebate
            || owned.entry_balance_rounding_cost != basis.entry_balance_rounding_cost
            || owned.entry_debit != basis.entry_debit
            || owned.private_revision != private_revision;
        if !changed {
            return Ok(());
        }
        owned.quantity = basis.quantity;
        owned.entry_average_price = basis.average_price;
        owned.entry_notional = basis.entry_notional;
        owned.entry_fee = basis.entry_fee;
        owned.entry_rebate = basis.entry_rebate;
        owned.entry_balance_rounding_cost = basis.entry_balance_rounding_cost;
        owned.entry_debit = basis.entry_debit;
        owned.private_revision = private_revision;
        if quantity_reduced {
            // A partial structural sale changes the exact remaining entry
            // basis, but it does not create a new leg. Preserve a conservative
            // per-contract origin/high-water for restart recovery by scaling
            // the exact prior walks to the residual quantity. Net proceeds are
            // deliberately cleared because fee and cent rounding are not
            // linear; the next live ladder walk will repopulate them exactly.
            owned.origin_liquidation_notional = scale_structural_notional(
                owned.origin_liquidation_notional,
                basis.quantity,
                prior_quantity,
            );
            owned.peak_liquidation_notional = scale_structural_notional(
                owned.peak_liquidation_notional,
                basis.quantity,
                prior_quantity,
            );
            owned.peak_liquidation_proceeds = MoneyMicros::ZERO;
        } else if quantity_changed {
            // Additional delayed fills make the old quantity-walk inapplicable
            // to the larger position. Retain lifecycle identity, but establish
            // fresh exact structural references for the expanded quantity.
            owned.peak_executable_bid = PriceMicros::ZERO;
            owned.peak_liquidation_proceeds = MoneyMicros::ZERO;
            owned.origin_liquidation_notional = MoneyMicros::ZERO;
            owned.peak_liquidation_notional = MoneyMicros::ZERO;
            owned.owned_leg_has_progressed = false;
        }
        self.persist_lifecycle()
    }
}

impl From<ExchangeView> for PositionState {
    fn from(view: ExchangeView) -> Self {
        Self {
            yes: view.yes_position,
            no: view.no_position,
        }
    }
}
impl OwnerState {
    fn account_conflict(&self) -> bool {
        self.unowned_position_conflict
            || (self.position.yes.raw() > 0 && self.position.no.raw() > 0)
    }
}
fn trim_ledger(ledger: &mut OwnershipLedger) {
    if ledger.client_order_ids.len() > 1_024 {
        let excess = ledger.client_order_ids.len() - 1_024;
        ledger.client_order_ids.drain(..excess);
    }
    if ledger.exchange_order_ids.len() > 1_024 {
        let excess = ledger.exchange_order_ids.len() - 1_024;
        ledger.exchange_order_ids.drain(..excess);
    }
}

fn trim_ids(ids: &mut Vec<String>) {
    if ids.len() > 1_024 {
        let excess = ids.len() - 1_024;
        ids.drain(..excess);
    }
}

fn write_json_atomic<T: Serialize>(
    path: &Path,
    value: &T,
    temporary_tag: &str,
    sync_parent: bool,
) -> Result<(), String> {
    let serialized = serde_json::to_vec(value).map_err(|error| error.to_string())?;
    let parent = path
        .parent()
        .ok_or_else(|| "persistence path has no parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    let temporary = path.with_extension(format!("tmp-{temporary_tag}"));
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| error.to_string())?;
    file.write_all(&serialized)
        .and_then(|()| file.sync_all())
        .map_err(|error| error.to_string())?;
    fs::rename(&temporary, path).map_err(|error| error.to_string())?;
    if sync_parent {
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}
fn stable_hash(value: &str) -> u64 {
    value.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
        hash.wrapping_mul(0x100000001b3)
            .wrapping_add(u64::from(byte))
    })
}

fn terminal_order_status(
    filled: QuantityCenticontracts,
    remaining: QuantityCenticontracts,
    requested: QuantityCenticontracts,
) -> bot_domain::OrderStatus {
    if !remaining.is_zero() {
        if filled.is_zero() {
            bot_domain::OrderStatus::Open
        } else {
            bot_domain::OrderStatus::PartiallyFilled
        }
    } else if filled == requested {
        bot_domain::OrderStatus::Filled
    } else if filled.is_zero() {
        bot_domain::OrderStatus::Cancelled
    } else {
        bot_domain::OrderStatus::PartiallyFilled
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CreateRequest, ExchangeView, ExecutionOwner, Gateway, MutationResult, OwnerEvent,
        entry_debit, notional,
    };
    use crate::sizing::exit_balance_rounding_cost;
    use bot_domain::{
        Ambiguity, EntryTimeInForce, LifecycleCandidate, LifecycleExitBasis, LifecycleKind,
        MoneyMicros, OrderAction, OrderStatus, Outcome, OwnedLifecycle, OwnedOrder,
        OwnedPositionBasis, PriceMicros, QuantityCenticontracts, RuntimeState,
        StructuralEntryBasis, StructuralLifecycleIdentity, TargetDecision, TargetSide,
    };
    use tempfile::tempdir;

    struct Fake {
        creates: usize,
        cancels: usize,
        sells: usize,
        requests: Vec<CreateRequest>,
        view: ExchangeView,
        next: MutationResult,
        next_cancel: Option<MutationResult>,
        hide_accepted_from_reconcile: bool,
        split_account_view_after_filled_sell: bool,
        cancel_removes_order: bool,
        operations: Vec<String>,
        expected_intent_path: Option<std::path::PathBuf>,
    }
    impl Default for Fake {
        fn default() -> Self {
            Self {
                creates: 0,
                cancels: 0,
                sells: 0,
                requests: Vec::new(),
                view: ExchangeView {
                    available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                    ..ExchangeView::default()
                },
                next: MutationResult::default(),
                next_cancel: None,
                hide_accepted_from_reconcile: false,
                split_account_view_after_filled_sell: false,
                cancel_removes_order: false,
                operations: Vec::new(),
                expected_intent_path: None,
            }
        }
    }
    impl Gateway for Fake {
        fn create(&mut self, request: CreateRequest) -> MutationResult {
            if let Some(path) = &self.expected_intent_path {
                let text = std::fs::read_to_string(path)
                    .expect("selected create intent must exist before gateway.create");
                let intent: super::CreateIntentLedger = serde_json::from_str(&text).unwrap();
                assert_eq!(
                    intent.market_ticker.as_deref(),
                    Some(request.ticker.as_str())
                );
                assert!(
                    intent
                        .pending_client_order_ids
                        .iter()
                        .any(|known| known == &request.client_order_id)
                );
            }
            self.creates += 1;
            self.operations.push(format!("create:{:?}", request.action));
            if request.action == bot_domain::OrderAction::Sell {
                self.sells += 1;
            }
            if matches!(&self.next, MutationResult::Accepted { .. })
                && !self.hide_accepted_from_reconcile
            {
                match (request.outcome, request.action) {
                    (bot_domain::Outcome::Yes, bot_domain::OrderAction::Buy) => {
                        self.view.yes_position += request.quantity;
                    }
                    (bot_domain::Outcome::Yes, bot_domain::OrderAction::Sell) => {
                        self.view.yes_position = QuantityCenticontracts::from_raw(
                            self.view
                                .yes_position
                                .raw()
                                .saturating_sub(request.quantity.raw())
                                .max(0),
                        );
                    }
                    (bot_domain::Outcome::No, bot_domain::OrderAction::Buy) => {
                        self.view.no_position += request.quantity;
                    }
                    (bot_domain::Outcome::No, bot_domain::OrderAction::Sell) => {
                        self.view.no_position = QuantityCenticontracts::from_raw(
                            self.view
                                .no_position
                                .raw()
                                .saturating_sub(request.quantity.raw())
                                .max(0),
                        );
                    }
                }
                if !self
                    .view
                    .resolved_client_order_ids
                    .iter()
                    .any(|known| known == &request.client_order_id)
                {
                    self.view
                        .resolved_client_order_ids
                        .push(request.client_order_id.clone());
                }
                if request.action == bot_domain::OrderAction::Sell
                    && self.split_account_view_after_filled_sell
                    && matches!(
                        &self.next,
                        MutationResult::Accepted { remaining, .. } if remaining.is_zero()
                    )
                {
                    self.view.unowned_position_conflict = true;
                }
            }
            self.requests.push(request);
            self.next.clone()
        }
        fn cancel(&mut self, order: &OwnedOrder) -> MutationResult {
            self.cancels += 1;
            self.operations.push("cancel".to_owned());
            let result = self
                .next_cancel
                .clone()
                .unwrap_or(MutationResult::Accepted {
                    exchange_order_id: None,
                    filled: QuantityCenticontracts::ZERO,
                    remaining: QuantityCenticontracts::ZERO,
                });
            if self.cancel_removes_order && matches!(result, MutationResult::Accepted { .. }) {
                self.view.owned_orders.retain(|known| {
                    known.client_order_id != order.client_order_id
                        && known.exchange_order_id != order.exchange_order_id
                });
            }
            result
        }
        fn reconcile(&mut self, _bot_id: &str, _ticker: &str) -> Result<ExchangeView, String> {
            Ok(self.view.clone())
        }
    }
    fn decision(version: u64, side: TargetSide) -> TargetDecision {
        let price = bot_domain::PriceMicros::from_decimal("0.40").unwrap();
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let expected_net = MoneyMicros::from_decimal("0.01").unwrap();
        TargetDecision {
            version,
            side,
            requested_funds: MoneyMicros::from_decimal("1").unwrap(),
            requested_quantity: Some(quantity),
            preferred_price: Some(price),
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 1.0,
            gross_edge: 0.1,
            expected_net,
            lifecycle: (side != TargetSide::Flat).then(|| LifecycleCandidate {
                candidate_id: format!("test:{version}:{side:?}"),
                structural_identity: None,
                kind: LifecycleKind::CatchUp,
                exit_basis: LifecycleExitBasis::FutureExecutableBid,
                side,
                quantity,
                entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
                entry_limit_price: price,
                entry_average_price: price,
                predicted_exit_top_price: PriceMicros::from_decimal("0.41").unwrap(),
                predicted_exit_average_price: PriceMicros::from_decimal("0.41").unwrap(),
                entry_notional: MoneyMicros::from_decimal("0.40").unwrap(),
                predicted_exit_notional: MoneyMicros::from_decimal("0.41").unwrap(),
                deadline_ms: 1_000,
                entry_fee: MoneyMicros::ZERO,
                entry_balance_rounding_cost: MoneyMicros::ZERO,
                exit_fee: MoneyMicros::ZERO,
                exit_balance_rounding_cost: MoneyMicros::ZERO,
                uncertainty_cost: MoneyMicros::ZERO,
                economic_margin_cost: MoneyMicros::ZERO,
                expected_net,
            }),
            horizon_ms: 1000,
            reason: "test".to_owned(),
            stale_after_ms: 1000,
        }
    }

    fn resting_buy(outcome: Outcome) -> OwnedOrder {
        OwnedOrder {
            bot_id: "btc-test".to_owned(),
            client_order_id: "resting".to_owned(),
            exchange_order_id: Some("exchange-resting".to_owned()),
            market_ticker: "K".to_owned(),
            outcome,
            action: OrderAction::Buy,
            price: PriceMicros::from_decimal("0.40").unwrap(),
            requested_quantity: QuantityCenticontracts::from_decimal("1").unwrap(),
            filled_quantity: QuantityCenticontracts::ZERO,
            remaining_quantity: QuantityCenticontracts::from_decimal("1").unwrap(),
            status: OrderStatus::Open,
            ambiguity: Ambiguity::None,
            intent_version: 1,
        }
    }

    fn structural_decision(
        version: u64,
        side: TargetSide,
        quantity: QuantityCenticontracts,
        price: PriceMicros,
        identity: StructuralLifecycleIdentity,
        candidate_id: &str,
    ) -> TargetDecision {
        let entry_fee = kalshi_runtime::estimate_taker_fee(
            price,
            quantity,
            kalshi_runtime::FeeSchedule::default(),
        );
        let entry_notional = notional(price, quantity);
        let debit = entry_debit(entry_notional, entry_fee);
        let entry_rounding = MoneyMicros::from_raw(
            debit
                .raw()
                .saturating_sub(entry_notional.raw())
                .saturating_sub(entry_fee.raw()),
        );
        let exit_price = PriceMicros::from_decimal("0.70").unwrap();
        let exit_notional = notional(exit_price, quantity);
        let exit_fee = kalshi_runtime::estimate_taker_fee(
            exit_price,
            quantity,
            kalshi_runtime::FeeSchedule::default(),
        );
        let exit_rounding = exit_balance_rounding_cost(exit_notional, exit_fee);
        let mut candidate = LifecycleCandidate {
            candidate_id: candidate_id.to_owned(),
            structural_identity: Some(identity),
            kind: LifecycleKind::SwingLeg,
            exit_basis: LifecycleExitBasis::StructuralTransition,
            side,
            quantity,
            entry_time_in_force: EntryTimeInForce::ImmediateOrCancel,
            entry_limit_price: price,
            entry_average_price: price,
            predicted_exit_top_price: exit_price,
            predicted_exit_average_price: exit_price,
            entry_notional,
            predicted_exit_notional: exit_notional,
            deadline_ms: 0,
            entry_fee,
            entry_balance_rounding_cost: entry_rounding,
            exit_fee,
            exit_balance_rounding_cost: exit_rounding,
            uncertainty_cost: MoneyMicros::ZERO,
            economic_margin_cost: MoneyMicros::ZERO,
            expected_net: MoneyMicros::ZERO,
        };
        candidate.expected_net = candidate.computed_expected_net();
        TargetDecision {
            version,
            side,
            requested_funds: MoneyMicros::from_decimal("0.50").unwrap(),
            requested_quantity: Some(quantity),
            preferred_price: Some(price),
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 1.0,
            gross_edge: 0.25,
            expected_net: candidate.expected_net,
            lifecycle: Some(candidate),
            horizon_ms: 0,
            reason: "strategy_transition:structural_leg".to_owned(),
            stale_after_ms: 250,
        }
    }

    #[test]
    fn owner_has_no_implicit_buying_power_before_account_reconciliation() {
        let owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        assert_eq!(owner.available_balance, MoneyMicros::ZERO);
    }

    #[test]
    fn selected_three_owner_has_no_arbitrary_local_quantity_ceiling() {
        let owner = ExecutionOwner::new("btc-test", "K", Fake::default());

        assert_eq!(owner.max_quantity.raw(), i64::MAX);
    }

    #[test]
    fn successor_reenable_reuses_the_retained_writer_lease() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &path).unwrap();
        owner.state.enabled = false;
        owner.state.runtime = RuntimeState::Connecting;

        let events = owner.set_enabled(true, &path).unwrap();

        assert!(owner.state.enabled);
        assert_eq!(owner.state.runtime, RuntimeState::TradingOn);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, OwnerEvent::Reconciled))
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, OwnerEvent::LeaseUnavailable(_)))
        );
    }

    #[test]
    fn same_side_resting_buy_blocks_duplicate_exposure() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake::default();
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.state.owned_orders.push(resting_buy(Outcome::Yes));
        owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 0);
    }

    #[test]
    fn selected_three_changed_resting_limit_cancels_before_any_replacement_create() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let resting = resting_buy(Outcome::Yes);
        let fake = Fake {
            view: ExchangeView {
                owned_orders: vec![resting.clone()],
                open_orders_complete: true,
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            cancel_removes_order: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.state.owned_orders = vec![resting];
        let mut changed = decision(2, TargetSide::Yes);
        let candidate = changed.lifecycle.as_mut().unwrap();
        candidate.candidate_id = "stable-selected-three-lifecycle".to_owned();
        candidate.entry_limit_price = PriceMicros::from_decimal("0.41").unwrap();
        candidate.entry_average_price = candidate.entry_limit_price;
        changed.preferred_price = Some(candidate.entry_limit_price);
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(&*candidate));

        owner.apply_decision(&changed, &path).unwrap();

        assert_eq!(owner.gateway.cancels, 1);
        assert_eq!(owner.gateway.creates, 0);
        assert!(
            owner
                .state
                .owned_orders
                .iter()
                .all(|order| order.remaining_quantity.is_zero())
        );
    }

    #[test]
    fn selected_three_partial_fill_with_changed_limit_cancels_only_the_unfilled_remainder() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let half = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let mut partial = resting_buy(Outcome::Yes);
        partial.filled_quantity = half;
        partial.remaining_quantity = half;
        let fake = Fake {
            view: ExchangeView {
                yes_position: half,
                owned_orders: vec![partial.clone()],
                open_orders_complete: true,
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            cancel_removes_order: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.state.owned_orders = vec![partial];
        let mut changed = decision(2, TargetSide::Yes);
        let candidate = changed.lifecycle.as_mut().unwrap();
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(&*candidate));
        candidate.entry_limit_price = PriceMicros::from_decimal("0.41").unwrap();
        candidate.entry_average_price = candidate.entry_limit_price;
        changed.preferred_price = Some(candidate.entry_limit_price);

        owner.apply_decision(&changed, &path).unwrap();

        assert_eq!(owner.gateway.operations, vec!["cancel".to_owned()]);
        assert_eq!(owner.state.position.yes, half);
        assert_eq!(owner.gateway.sells, 0);
        assert_eq!(owner.gateway.creates, 0);
        assert!(
            owner
                .state
                .owned_orders
                .iter()
                .all(|order| order.remaining_quantity.is_zero())
        );
    }

    #[test]
    fn selected_three_zero_fee_resting_candidate_uses_maker_affordability_at_submission() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                available_balance: Some(MoneyMicros::from_decimal("0.40").unwrap()),
                open_orders_complete: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let mut maker_decision = decision(2, TargetSide::Yes);
        maker_decision.requested_funds = MoneyMicros::from_decimal("0.40").unwrap();

        let events = owner.apply_decision(&maker_decision, &path).unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, OwnerEvent::Created(_)))
        );
        let request = owner.gateway.requests.first().unwrap();
        assert_eq!(request.price.to_decimal(), "0.4");
        assert_eq!(request.quantity.to_decimal(), "1");
    }

    #[test]
    fn selected_three_ioc_carries_taker_economics_and_venue_lifetime_together() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                available_balance: Some(MoneyMicros::from_decimal("1.00").unwrap()),
                open_orders_complete: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("selected-three-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let mut decision = decision(2, TargetSide::Yes);
        let candidate = decision.lifecycle.as_mut().unwrap();
        candidate.entry_time_in_force = EntryTimeInForce::ImmediateOrCancel;
        candidate.entry_fee = kalshi_runtime::estimate_taker_fee(
            candidate.entry_limit_price,
            candidate.quantity,
            owner.fees,
        );
        candidate.predicted_exit_top_price = PriceMicros::from_decimal("0.60").unwrap();
        candidate.predicted_exit_average_price = PriceMicros::from_decimal("0.60").unwrap();
        candidate.predicted_exit_notional = MoneyMicros::from_decimal("0.60").unwrap();
        candidate.expected_net = candidate.computed_expected_net();
        decision.expected_net = candidate.expected_net;

        owner.apply_decision(&decision, &path).unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(
            owner.gateway.requests[0].time_in_force,
            kalshi_runtime::OrderTimeInForce::ImmediateOrCancel
        );
    }

    #[test]
    fn terminal_partial_ioc_owns_only_the_fill_and_its_exact_debit() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let filled = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let fake = Fake {
            view: ExchangeView {
                available_balance: Some(MoneyMicros::from_decimal("1.00").unwrap()),
                open_orders_complete: true,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("partial-ioc".to_owned()),
                filled,
                remaining: QuantityCenticontracts::ZERO,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("selected-three-partial", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let mut decision = decision(3, TargetSide::Yes);
        let candidate = decision.lifecycle.as_mut().unwrap();
        candidate.entry_time_in_force = EntryTimeInForce::ImmediateOrCancel;
        candidate.entry_fee = kalshi_runtime::estimate_taker_fee(
            candidate.entry_limit_price,
            candidate.quantity,
            owner.fees,
        );
        candidate.predicted_exit_top_price = PriceMicros::from_decimal("0.60").unwrap();
        candidate.predicted_exit_average_price = PriceMicros::from_decimal("0.60").unwrap();
        candidate.predicted_exit_notional = MoneyMicros::from_decimal("0.60").unwrap();
        candidate.expected_net = candidate.computed_expected_net();
        decision.expected_net = candidate.expected_net;
        let fill_fee =
            kalshi_runtime::estimate_taker_fee(candidate.entry_limit_price, filled, owner.fees);
        let expected_debit = entry_debit(notional(candidate.entry_limit_price, filled), fill_fee);

        owner.apply_decision(&decision, &path).unwrap();

        let owned_lifecycle = owner.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(owned_lifecycle.quantity, filled);
        assert_eq!(owned_lifecycle.entry_debit, expected_debit);
        assert_eq!(owned_lifecycle.peak_executable_bid, PriceMicros::ZERO);
        assert_eq!(
            owner.state.owned_orders[0].status,
            OrderStatus::PartiallyFilled
        );
        assert!(owner.filled_entry_awaiting_position());
    }

    #[test]
    fn selected_three_serial_cycle_enters_holds_flattens_then_requires_newer_reversal_decision() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                open_orders_complete: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();

        let mut enter_yes = decision(1, TargetSide::Yes);
        enter_yes.lifecycle.as_mut().unwrap().candidate_id = "selected-three:stable:yes".to_owned();
        owner.apply_decision(&enter_yes, &path).unwrap();
        assert_eq!(owner.gateway.operations, vec!["create:Buy".to_owned()]);
        assert_eq!(
            owner.state.position.yes,
            QuantityCenticontracts::from_decimal("1").unwrap()
        );

        let mut hold_yes = decision(2, TargetSide::Yes);
        hold_yes.lifecycle.as_mut().unwrap().candidate_id = "selected-three:stable:yes".to_owned();
        owner.apply_decision(&hold_yes, &path).unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec!["create:Buy".to_owned()],
            "a revalidated stable lifecycle must not duplicate exposure"
        );

        owner
            .apply_decision(&decision(3, TargetSide::Flat), &path)
            .unwrap();
        assert!(owner.state.position.is_flat());
        assert!(owner.state.owned_lifecycle.is_none());
        assert_eq!(
            owner.gateway.operations,
            vec!["create:Buy".to_owned(), "create:Sell".to_owned()]
        );

        owner
            .apply_decision(&decision(3, TargetSide::No), &path)
            .unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec!["create:Buy".to_owned(), "create:Sell".to_owned()],
            "the decision that caused Flat cannot also acquire its replacement"
        );

        let mut enter_no = decision(4, TargetSide::No);
        enter_no.lifecycle.as_mut().unwrap().candidate_id = "selected-three:stable:no".to_owned();
        owner.apply_decision(&enter_no, &path).unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec![
                "create:Buy".to_owned(),
                "create:Sell".to_owned(),
                "create:Buy".to_owned(),
            ]
        );
        assert_eq!(owner.gateway.requests.last().unwrap().outcome, Outcome::No);
        assert_eq!(
            owner.state.position.no,
            QuantityCenticontracts::from_decimal("1").unwrap()
        );
    }

    #[test]
    fn entry_owned_target_rests_gtc_once_and_records_live_bid_high_water() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let target_price = PriceMicros::from_decimal("0.55").unwrap();
        let fake = Fake {
            next: MutationResult::Accepted {
                exchange_order_id: Some("resting-target-exit".to_owned()),
                filled: QuantityCenticontracts::ZERO,
                remaining: quantity,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();
        owner.state.position.yes = quantity;
        let mut lifecycle = decision(1, TargetSide::Yes).lifecycle.unwrap();
        lifecycle.quantity = quantity;
        lifecycle.predicted_exit_top_price = target_price;
        lifecycle.predicted_exit_average_price = target_price;
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(&lifecycle));
        owner.set_liquidation_price(Outcome::Yes, PriceMicros::from_decimal("0.12").unwrap());

        let first = TargetDecision::flat_at_owned_limit(
            1,
            MoneyMicros::from_decimal("0.10").unwrap(),
            quantity,
            target_price,
            "target reached",
        );
        let first_events = owner.apply_decision(&first, &lease_path).unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.gateway.sells, 1);
        assert_eq!(owner.gateway.requests[0].action, OrderAction::Sell);
        assert_eq!(owner.gateway.requests[0].quantity, quantity);
        assert_eq!(owner.gateway.requests[0].price, target_price);
        assert_eq!(
            owner.gateway.requests[0].time_in_force,
            kalshi_runtime::OrderTimeInForce::GoodTillCanceled
        );
        assert_eq!(
            owner
                .state
                .owned_lifecycle
                .as_ref()
                .unwrap()
                .peak_executable_bid,
            PriceMicros::from_decimal("0.12").unwrap()
        );
        assert!(first_events.contains(&OwnerEvent::Created(
            owner.gateway.requests[0].client_order_id.clone()
        )));

        let repeated = TargetDecision::flat_at_owned_limit(
            2,
            MoneyMicros::from_decimal("0.10").unwrap(),
            quantity,
            target_price,
            "target remains reached",
        );
        let repeated_events = owner.apply_decision(&repeated, &lease_path).unwrap();

        assert_eq!(repeated_events, vec![OwnerEvent::Reconciled]);
        assert_eq!(
            owner.gateway.creates, 1,
            "the resting exit must not duplicate"
        );
    }

    #[test]
    fn same_lifecycle_hold_only_advances_persisted_executable_bid_high_water() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &lease_path).unwrap();
        owner.state.position.yes = quantity;

        let mut original_candidate = decision(1, TargetSide::Yes).lifecycle.unwrap();
        original_candidate.candidate_id = "immutable-owned-lifecycle".to_owned();
        original_candidate.deadline_ms = 30_000;
        original_candidate.predicted_exit_average_price =
            PriceMicros::from_decimal("0.55").unwrap();
        let original = OwnedLifecycle::from(&original_candidate);
        owner.state.owned_lifecycle = Some(original.clone());

        let mut fresh_hold = decision(2, TargetSide::Yes);
        let fresh_candidate = fresh_hold.lifecycle.as_mut().unwrap();
        fresh_candidate.candidate_id = original.candidate_id.clone();
        fresh_candidate.deadline_ms = 5_000;
        fresh_candidate.predicted_exit_average_price = PriceMicros::from_decimal("0.41").unwrap();
        let observed_bid = fresh_candidate.entry_limit_price;

        let events = owner.apply_decision(&fresh_hold, &lease_path).unwrap();

        assert_eq!(events, vec![OwnerEvent::Reconciled]);
        let updated = owner.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(updated.candidate_id, original.candidate_id);
        assert_eq!(updated.deadline_ms, original.deadline_ms);
        assert_eq!(
            updated.predicted_exit_average_price,
            original.predicted_exit_average_price
        );
        assert_eq!(updated.entry_debit, original.entry_debit);
        assert_eq!(updated.peak_executable_bid, observed_bid);
        assert_eq!(owner.gateway.creates, 0);
    }

    #[test]
    fn urgent_no_reduction_uses_its_wire_bid_and_ioc_lifetime() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            view: ExchangeView {
                no_position: quantity,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("flatten".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_liquidation_price(Outcome::Yes, PriceMicros::from_decimal("0.61").unwrap());
        owner.set_liquidation_price(Outcome::No, PriceMicros::from_decimal("0.37").unwrap());
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();
        let sell = owner
            .gateway
            .requests
            .iter()
            .find(|request| request.action == OrderAction::Sell)
            .unwrap();
        assert_eq!(
            (sell.outcome, sell.price),
            (Outcome::No, PriceMicros::from_decimal("0.37").unwrap())
        );
        assert_eq!(
            sell.time_in_force,
            kalshi_runtime::OrderTimeInForce::ImmediateOrCancel
        );
    }

    #[test]
    fn flatten_conflict_preserves_create_identity_until_exchange_truth_resolves_it() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            view: ExchangeView {
                yes_position: quantity,
                ..Default::default()
            },
            next: MutationResult::Conflict {
                code: "HTTP 409".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert!(owner.state.pending_client_order_id.is_some());
    }
    #[test]
    fn ambiguous_create_is_not_retried_by_a_new_decision() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.runtime, bot_domain::RuntimeState::Faulted);
        owner
            .apply_decision(&decision(3, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, bot_domain::Ambiguity::CreateUnknown);
    }

    #[test]
    fn empty_complete_order_page_cannot_invent_authoritative_create_absence() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                // Kalshi's documented GetOrders contract has no client-order-id
                // filter and may omit archived rows. Completeness for open
                // orders therefore is not a negative witness for a create known
                // only by client ID.
                open_orders_complete: true,
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            next: MutationResult::Ambiguous {
                operation: "create timeout after send".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        let pending = owner.state.pending_client_order_id.clone().unwrap();

        let events = owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(
            owner.state.pending_client_order_id.as_deref(),
            Some(pending.as_str())
        );
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert!(events.contains(&OwnerEvent::AmbiguousBlocked));
    }

    #[test]
    fn ambiguous_create_is_resolved_by_a_fresh_account_snapshot() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        let pending = owner
            .state
            .pending_client_order_id
            .clone()
            .expect("ambiguous create records client id");
        owner.gateway.view.resolved_client_order_ids.push(pending);
        owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, bot_domain::Ambiguity::None);
    }

    #[test]
    fn unowned_conflict_never_flattens_account_position() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                unowned_position_conflict: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(false, &path).unwrap();
        assert_eq!(owner.gateway.sells, 0);
        assert_eq!(
            owner.state.runtime,
            bot_domain::RuntimeState::StoppedWithPosition
        );
    }

    #[test]
    fn account_disagreement_blocks_new_exposure_while_trading_is_enabled() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &path).unwrap();
        owner.sync_exchange_view(ExchangeView {
            unowned_position_conflict: true,
            open_orders_complete: true,
            ..Default::default()
        });
        owner.gateway.view.unowned_position_conflict = true;
        let events = owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 0);
        assert_eq!(owner.state.runtime, RuntimeState::Faulted);
        assert!(events.iter().any(
            |event| matches!(event, OwnerEvent::Fault(message) if message.contains("disagrees"))
        ));
    }

    #[test]
    fn cleared_account_disagreement_recovers_without_creating_in_the_same_cycle() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &path).unwrap();
        owner.sync_exchange_view(ExchangeView {
            unowned_position_conflict: true,
            open_orders_complete: true,
            ..Default::default()
        });
        owner.gateway.view = ExchangeView {
            open_orders_complete: true,
            ..Default::default()
        };

        let events = owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 0);
        assert!(!owner.state.unowned_position_conflict);
        assert_eq!(owner.state.runtime, RuntimeState::TradingOn);
        assert_eq!(events, vec![OwnerEvent::Reconciled]);
    }

    #[test]
    fn off_releases_lease_only_after_flat_witness() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                yes_position: QuantityCenticontracts::from_decimal("1").unwrap(),
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("x".to_owned()),
                filled: QuantityCenticontracts::from_decimal("1").unwrap(),
                remaining: QuantityCenticontracts::ZERO,
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let events = owner.set_enabled(false, &path).unwrap();
        assert!(events.iter().any(|event| matches!(event, OwnerEvent::Flat)));
        assert!(owner.gateway.sells >= 1);
        assert_eq!(owner.state.runtime, bot_domain::RuntimeState::ReadyOff);
    }

    #[test]
    fn partial_fill_close_uses_exclusive_owner_exact_quantity_after_cancelling_remainder() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let half = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let mut partial = resting_buy(Outcome::Yes);
        partial.filled_quantity = half;
        partial.remaining_quantity = half;
        let fake = Fake {
            view: ExchangeView {
                yes_position: half,
                owned_orders: vec![partial],
                open_orders_complete: true,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("flatten-partial".to_owned()),
                filled: half,
                remaining: QuantityCenticontracts::ZERO,
            },
            cancel_removes_order: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();

        assert_eq!(
            owner.gateway.operations,
            vec!["cancel".to_owned(), "create:Sell".to_owned()]
        );
        let close = owner.gateway.requests.last().unwrap();
        assert_eq!(close.action, OrderAction::Sell);
        assert_eq!(close.outcome, Outcome::Yes);
        assert_eq!(close.quantity, half);
        assert!(!close.reduce_only);
        assert_eq!(owner.state.runtime, RuntimeState::ReadyOff);
    }

    #[test]
    fn off_waits_when_cancel_accept_is_not_yet_absent_from_orders() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let half = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let mut partial = resting_buy(Outcome::Yes);
        partial.filled_quantity = half;
        partial.remaining_quantity = half;
        let fake = Fake {
            view: ExchangeView {
                yes_position: half,
                owned_orders: vec![partial],
                open_orders_complete: true,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("flatten-must-wait".to_owned()),
                filled: half,
                remaining: QuantityCenticontracts::ZERO,
            },
            cancel_removes_order: false,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let events = owner.set_enabled(false, &path).unwrap();

        assert_eq!(owner.gateway.sells, 0);
        assert_eq!(owner.gateway.operations, vec!["cancel".to_owned()]);
        assert_eq!(owner.state.runtime, RuntimeState::StoppedWithPosition);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, OwnerEvent::WaitingForFlat))
        );
    }

    #[test]
    fn stale_background_view_cannot_erase_live_owned_exposure() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &path).unwrap();
        owner.state.owned_orders.push(resting_buy(Outcome::Yes));

        owner.sync_exchange_view(ExchangeView {
            open_orders_complete: true,
            ..Default::default()
        });
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();

        assert_eq!(owner.gateway.creates, 0);
        assert!(
            owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
        );

        owner.state.owned_orders.clear();
        owner.state.position.yes = QuantityCenticontracts::from_decimal("1.00").unwrap();
        owner.sync_exchange_view(ExchangeView {
            open_orders_complete: true,
            ..Default::default()
        });
        owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 0);
        assert_eq!(
            owner.state.position.yes,
            QuantityCenticontracts::from_decimal("1.00").unwrap()
        );
    }

    #[test]
    fn reversal_requires_a_fresh_decision_after_the_sell() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                yes_position: QuantityCenticontracts::from_decimal("1").unwrap(),
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("x".to_owned()),
                filled: QuantityCenticontracts::from_decimal("1").unwrap(),
                remaining: QuantityCenticontracts::ZERO,
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.state.position.yes = QuantityCenticontracts::from_decimal("1").unwrap();
        let first = owner
            .apply_decision(&decision(1, TargetSide::No), &path)
            .unwrap();
        assert_eq!(owner.gateway.operations, vec!["create:Sell".to_owned()]);
        assert!(
            first
                .iter()
                .any(|event| matches!(event, OwnerEvent::Reconciled))
        );

        owner
            .apply_decision(&decision(2, TargetSide::No), &path)
            .unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec!["create:Sell".to_owned(), "create:Buy".to_owned()]
        );
    }

    #[test]
    fn no_to_yes_reversal_cancels_remainder_and_sells_only_partial_fill_before_buying() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let half = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let mut partial = resting_buy(Outcome::No);
        partial.filled_quantity = half;
        partial.remaining_quantity = half;
        let fake = Fake {
            view: ExchangeView {
                no_position: half,
                owned_orders: vec![partial],
                open_orders_complete: true,
                available_balance: Some(MoneyMicros::from_decimal("100.00").unwrap()),
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("accepted".to_owned()),
                filled: half,
                remaining: QuantityCenticontracts::ZERO,
            },
            cancel_removes_order: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();

        owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec!["cancel".to_owned(), "create:Sell".to_owned()]
        );
        let sell = owner.gateway.requests.last().unwrap();
        assert_eq!(
            (sell.outcome, sell.action, sell.quantity),
            (Outcome::No, OrderAction::Sell, half)
        );
        assert!(owner.state.position.is_flat());

        owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert_eq!(owner.gateway.operations.last().unwrap(), "create:Buy");
        assert_eq!(owner.gateway.requests.last().unwrap().outcome, Outcome::Yes);
    }

    #[test]
    fn selected_lifecycle_survives_filled_exposure_and_owner_restart() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let ownership_path = directory.path().join("ownership.json");
        let quantity = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let mut first = ExecutionOwner::new("btc-test", "K", Fake::default());
        first.set_ownership_path(&ownership_path).unwrap();
        first.set_enabled(true, &lease_path).unwrap();
        let selected = decision(1, TargetSide::Yes);
        let candidate_id = selected.lifecycle.as_ref().unwrap().candidate_id.clone();
        first.apply_decision(&selected, &lease_path).unwrap();
        assert_eq!(first.state.position.yes, quantity);
        assert_eq!(
            first.state.owned_lifecycle.as_ref().unwrap().candidate_id,
            candidate_id
        );
        drop(first);

        let mut restarted = ExecutionOwner::new(
            "btc-test",
            "K",
            Fake {
                view: ExchangeView {
                    yes_position: quantity,
                    open_orders_complete: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        restarted.set_ownership_path(ownership_path).unwrap();
        assert_eq!(
            restarted
                .state
                .owned_lifecycle
                .as_ref()
                .unwrap()
                .candidate_id,
            candidate_id
        );
    }

    #[test]
    fn same_side_lifecycle_change_requires_confirmed_flat_and_fresh_decision() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &lease_path).unwrap();

        let entry = decision(1, TargetSide::Yes);
        owner.apply_decision(&entry, &lease_path).unwrap();
        let original_id = owner
            .state
            .owned_lifecycle
            .as_ref()
            .unwrap()
            .candidate_id
            .clone();

        let mut replacement = decision(2, TargetSide::Yes);
        let candidate = replacement.lifecycle.as_mut().unwrap();
        candidate.kind = LifecycleKind::Settle;
        candidate.exit_basis = LifecycleExitBasis::SettlementValue;
        let replacement_id = candidate.candidate_id.clone();
        let transition = owner.apply_decision(&replacement, &lease_path).unwrap();
        assert_eq!(
            owner.gateway.operations,
            vec!["create:Buy".to_owned(), "create:Sell".to_owned()]
        );
        assert!(owner.state.position.is_flat());
        assert!(owner.state.owned_lifecycle.is_none());
        assert!(transition.contains(&OwnerEvent::Reconciled));
        assert_ne!(original_id, replacement_id);

        let mut fresh_replacement = decision(3, TargetSide::Yes);
        let candidate = fresh_replacement.lifecycle.as_mut().unwrap();
        candidate.kind = LifecycleKind::Settle;
        candidate.exit_basis = LifecycleExitBasis::SettlementValue;
        owner
            .apply_decision(&fresh_replacement, &lease_path)
            .unwrap();
        assert_eq!(owner.gateway.operations.last().unwrap(), "create:Buy");
        assert_eq!(
            owner.state.owned_lifecycle.as_ref().unwrap().kind,
            LifecycleKind::Settle
        );
    }

    #[test]
    fn stale_view_cannot_reinflate_position_after_a_confirmed_reversal_sell() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            view: ExchangeView {
                yes_position: quantity,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("sell".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.state.position.yes = quantity;
        owner
            .apply_decision(&decision(1, TargetSide::No), &path)
            .unwrap();
        assert!(owner.state.position.is_flat());

        owner.sync_exchange_view(ExchangeView {
            yes_position: quantity,
            open_orders_complete: true,
            ..Default::default()
        });
        assert!(owner.state.position.is_flat());
    }

    #[test]
    fn rate_limited_create_is_definitive_and_obeys_local_backoff() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::RateLimited {
                code: "too many requests".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        let first = owner
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        assert!(first.iter().any(|event| matches!(
            event,
            OwnerEvent::RateLimited {
                code,
                retry_after_ms: 250
            } if code == "too many requests"
        )));
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert!(owner.state.pending_client_order_id.is_none());
        let second = owner
            .apply_decision(&decision(2, TargetSide::Yes), &path)
            .unwrap();
        assert!(second.iter().any(|event| matches!(
            event,
            OwnerEvent::RateLimited { code, .. } if code == "local rate-limit backoff"
        )));
        assert_eq!(owner.gateway.creates, 1);
    }

    #[test]
    fn accepted_create_remains_owned_without_fault_while_account_view_lags() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let ownership_path = directory.path().join("ownership.json");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            next: MutationResult::Accepted {
                exchange_order_id: Some("accepted-but-lagging".to_owned()),
                filled: QuantityCenticontracts::ZERO,
                remaining: quantity,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.set_enabled(true, &lease_path).unwrap();
        let mut first_decision = decision(1, TargetSide::Yes);
        first_decision.lifecycle.as_mut().unwrap().candidate_id = "stable-lagging-order".to_owned();
        let first = owner.apply_decision(&first_decision, &lease_path).unwrap();
        assert!(
            first
                .iter()
                .any(|event| matches!(event, OwnerEvent::Created(_)))
        );
        assert!(
            !first
                .iter()
                .any(|event| matches!(event, OwnerEvent::Fault(_)))
        );
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert_eq!(owner.state.runtime, RuntimeState::TradingOn);
        assert!(owner.state.owned_orders.iter().any(|order| {
            order.exchange_order_id.as_deref() == Some("accepted-but-lagging")
                && order.remaining_quantity == quantity
        }));

        let mut next_decision = decision(2, TargetSide::Yes);
        next_decision.lifecycle.as_mut().unwrap().candidate_id = "stable-lagging-order".to_owned();
        owner.apply_decision(&next_decision, &lease_path).unwrap();
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        let ledger: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(ownership_path).unwrap()).unwrap();
        // The durable pending identity deliberately survives until the next
        // ledger transition so a crash inside the REST visibility window
        // cannot permit a duplicate create after restart.
        assert_eq!(
            ledger["pending_client_order_ids"].as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn filled_entry_cannot_duplicate_while_position_view_lags() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            next: MutationResult::Accepted {
                exchange_order_id: Some("filled-before-position".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();
        let mut first = decision(1, TargetSide::No);
        first.lifecycle.as_mut().unwrap().candidate_id = "stable-filled-entry".to_owned();
        owner.apply_decision(&first, &lease_path).unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert!(owner.state.position.is_flat());
        assert!(owner.state.owned_lifecycle.is_some());
        assert!(owner.state.owned_orders.iter().any(|order| {
            order.action == OrderAction::Buy
                && order.outcome == Outcome::No
                && order.filled_quantity == quantity
                && order.remaining_quantity.is_zero()
        }));

        let flat_events = owner
            .apply_decision(&decision(2, TargetSide::Flat), &lease_path)
            .unwrap();
        assert_eq!(flat_events, vec![OwnerEvent::Reconciled]);
        assert!(owner.state.owned_lifecycle.is_some());

        let mut repeated = decision(3, TargetSide::No);
        repeated.lifecycle.as_mut().unwrap().candidate_id = "stable-filled-entry".to_owned();
        let repeated_events = owner.apply_decision(&repeated, &lease_path).unwrap();
        assert_eq!(repeated_events, vec![OwnerEvent::Reconciled]);
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.owned_orders.len(), 1);
    }

    #[test]
    fn shutdown_cannot_claim_flat_while_filled_entry_position_lags() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            next: MutationResult::Accepted {
                exchange_order_id: Some("filled-before-shutdown".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();
        let mut entry = decision(1, TargetSide::No);
        entry.lifecycle.as_mut().unwrap().candidate_id = "shutdown-filled-entry".to_owned();
        owner.apply_decision(&entry, &lease_path).unwrap();
        owner.gateway.view.owned_orders = owner.state.owned_orders.clone();
        owner.gateway.view.resolved_client_order_ids = owner
            .state
            .owned_orders
            .iter()
            .map(|order| order.client_order_id.clone())
            .collect();
        owner.gateway.view.open_orders_complete = true;

        let cleanup = owner.cleanup(&lease_path).unwrap();

        assert!(cleanup.contains(&OwnerEvent::WaitingForFlat));
        assert!(!cleanup.contains(&OwnerEvent::Flat));
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.gateway.sells, 0);
        assert!(owner.state.owned_lifecycle.is_some());
        assert_eq!(owner.state.runtime, RuntimeState::StoppedWithPosition);
    }

    #[test]
    fn immediate_shutdown_cancels_accepted_order_before_account_view_visibility() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let fake = Fake {
            next: MutationResult::Accepted {
                exchange_order_id: Some("accepted-before-shutdown".to_owned()),
                filled: QuantityCenticontracts::ZERO,
                remaining: quantity,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap();

        let events = owner.set_enabled(false, &lease_path).unwrap();

        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.gateway.cancels, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert!(
            owner
                .state
                .owned_orders
                .iter()
                .all(|order| order.remaining_quantity.is_zero())
        );
        assert!(events.contains(&OwnerEvent::Flat));
    }

    #[test]
    fn filled_flatten_waits_for_consistent_account_view_without_duplicate_sell() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("5").unwrap();
        let fake = Fake {
            view: ExchangeView {
                yes_position: quantity,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("accepted-close".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            split_account_view_after_filled_sell: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();

        let events = owner
            .apply_decision(&decision(1, TargetSide::Flat), &lease_path)
            .unwrap();

        assert_eq!(owner.gateway.sells, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert!(owner.state.unowned_position_conflict);
        assert_eq!(owner.state.runtime, RuntimeState::Stopping);
        assert!(events.contains(&OwnerEvent::AmbiguousBlocked));
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, OwnerEvent::Fault(_)))
        );

        owner.gateway.view.unowned_position_conflict = false;
        let confirmed = owner
            .apply_decision(&decision(2, TargetSide::Flat), &lease_path)
            .unwrap();

        assert_eq!(owner.gateway.sells, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert!(!owner.state.unowned_position_conflict);
        assert!(owner.state.position.is_flat());
        assert_eq!(owner.state.runtime, RuntimeState::TradingOn);
        assert!(
            !confirmed
                .iter()
                .any(|event| matches!(event, OwnerEvent::Fault(_)))
        );
    }

    #[test]
    fn filled_exit_survives_zero_then_stale_position_pages_without_a_second_sell() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let quantity = QuantityCenticontracts::from_decimal("5").unwrap();
        let fake = Fake {
            view: ExchangeView {
                yes_position: quantity,
                ..Default::default()
            },
            next: MutationResult::Accepted {
                exchange_order_id: Some("accepted-close-before-position".to_owned()),
                filled: quantity,
                remaining: QuantityCenticontracts::ZERO,
            },
            hide_accepted_from_reconcile: true,
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &lease_path).unwrap();

        let waiting = owner
            .apply_decision(&decision(1, TargetSide::Flat), &lease_path)
            .unwrap();
        assert_eq!(owner.gateway.sells, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert!(waiting.contains(&OwnerEvent::AmbiguousBlocked));

        owner.gateway.view.yes_position = QuantityCenticontracts::ZERO;
        let confirmed = owner
            .apply_decision(&decision(2, TargetSide::Flat), &lease_path)
            .unwrap();
        assert_eq!(owner.gateway.sells, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert!(owner.state.position.is_flat());
        assert!(!confirmed.contains(&OwnerEvent::AmbiguousBlocked));

        owner.gateway.view.yes_position = quantity;
        owner.sync_exchange_view(owner.gateway.view.clone());
        owner
            .apply_decision(&decision(3, TargetSide::Flat), &lease_path)
            .unwrap();

        assert_eq!(owner.gateway.sells, 1, "a stale page must not oversell");
        assert!(owner.state.position.is_flat());
    }

    #[test]
    fn wire_equivalent_no_order_preserves_live_and_durable_lifecycle_intent() {
        let lifecycle =
            OwnedLifecycle::from(decision(1, TargetSide::No).lifecycle.as_ref().unwrap());
        let local = resting_buy(Outcome::No);
        let mut wire = local.clone();
        wire.outcome = Outcome::Yes;
        wire.action = OrderAction::Sell;
        wire.price = PriceMicros::from_decimal("0.60").unwrap();

        let mut live = ExecutionOwner::new("btc-test", "K", Fake::default());
        live.state.owned_lifecycle = Some(lifecycle.clone());
        live.state.owned_orders = vec![local];
        live.sync_exchange_view(ExchangeView {
            owned_orders: vec![wire.clone()],
            open_orders_complete: true,
            ..Default::default()
        });
        assert_eq!(live.state.owned_orders.len(), 1);
        assert_eq!(live.state.owned_orders[0].outcome, Outcome::No);
        assert_eq!(live.state.owned_orders[0].action, OrderAction::Buy);
        assert_eq!(live.state.owned_orders[0].price.to_decimal(), "0.4");

        let mut recovered = ExecutionOwner::new("btc-test", "K", Fake::default());
        recovered.state.owned_lifecycle = Some(lifecycle);
        recovered.sync_exchange_view(ExchangeView {
            owned_orders: vec![wire],
            open_orders_complete: true,
            ..Default::default()
        });
        assert_eq!(recovered.state.owned_orders.len(), 1);
        assert_eq!(recovered.state.owned_orders[0].outcome, Outcome::No);
        assert_eq!(recovered.state.owned_orders[0].action, OrderAction::Buy);
        assert_eq!(recovered.state.owned_orders[0].price.to_decimal(), "0.4");
    }

    #[test]
    fn confirmed_flat_clears_stale_unfilled_lifecycle() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(
            decision(1, TargetSide::No).lifecycle.as_ref().unwrap(),
        ));

        owner
            .apply_decision(&decision(2, TargetSide::Flat), &lease_path)
            .unwrap();

        assert!(owner.state.owned_lifecycle.is_none());
        assert!(owner.state.position.is_flat());
        assert!(owner.state.owned_orders.is_empty());
    }

    #[test]
    fn cancel_conflict_requires_complete_absence_before_flattening() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let order = resting_buy(Outcome::Yes);
        let fake = Fake {
            view: ExchangeView {
                owned_orders: vec![order],
                open_orders_complete: false,
                ..Default::default()
            },
            next_cancel: Some(MutationResult::Conflict {
                code: "not found".to_owned(),
            }),
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();
        assert_eq!(owner.state.ambiguity, Ambiguity::CancelUnknown);
        assert_eq!(owner.gateway.sells, 0);

        owner.gateway.view.owned_orders.clear();
        owner.cleanup(&path).unwrap();
        assert_eq!(owner.state.ambiguity, Ambiguity::CancelUnknown);
        assert_eq!(owner.gateway.sells, 0);

        owner.gateway.view.open_orders_complete = true;
        owner.cleanup(&path).unwrap();
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert_eq!(owner.state.runtime, RuntimeState::ReadyOff);
        assert_eq!(owner.gateway.sells, 0);
    }

    #[test]
    fn unresolved_create_blocks_additional_mutations_until_reconciled() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let ownership_path = directory.path().join("ownership.json");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.set_enabled(true, &lease_path).unwrap();
        owner
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap();
        let original_unknown = owner.pending_create_ids[0].clone();
        owner.gateway.view.yes_position = QuantityCenticontracts::from_decimal("1").unwrap();

        let events = owner
            .apply_decision(&decision(2, TargetSide::Flat), &lease_path)
            .unwrap();

        assert_eq!(events, vec![OwnerEvent::AmbiguousBlocked]);
        assert_eq!(owner.gateway.sells, 0);
        assert_eq!(owner.pending_create_ids.len(), 1);
        assert_eq!(owner.pending_create_ids[0], original_unknown);
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert_eq!(owner.state.runtime, RuntimeState::Stopping);
        let ledger: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(ownership_path).unwrap()).unwrap();
        assert_eq!(
            ledger["pending_client_order_ids"].as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn finalized_market_proof_retires_bound_legacy_ambiguity_without_a_new_mutation() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let lease_path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut first = ExecutionOwner::new("btc-test", "K-FINAL", fake);
        first.set_ownership_path(&ownership_path).unwrap();
        first.set_enabled(true, &lease_path).unwrap();
        first
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap();
        assert_eq!(first.pending_create_ids.len(), 1);
        drop(first);

        let mut recovered = ExecutionOwner::new("btc-test", "K-NEXT", Fake::default());
        recovered.set_ownership_path(&ownership_path).unwrap();
        assert_eq!(recovered.recovery_market_ticker(), Some("K-FINAL"));
        recovered
            .reconcile_terminal_recovery("K-FINAL", ExchangeView::default(), true)
            .unwrap();

        assert!(recovered.pending_create_ids.is_empty());
        assert_eq!(recovered.state.ambiguity, Ambiguity::None);
        assert!(recovered.state.owned_lifecycle.is_none());
        assert_eq!(recovered.recovery_market_ticker(), None);
        let ledger: super::OwnershipLedger =
            serde_json::from_str(&std::fs::read_to_string(&ownership_path).unwrap()).unwrap();
        assert!(ledger.pending_client_order_ids.is_empty());
        assert!(ledger.market_ticker.is_none());
    }

    #[test]
    fn unresolved_predecessor_cleanup_preserves_its_exact_recovery_ticker() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let lease_path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut first = ExecutionOwner::new("btc-test", "KXBTC15M-EXACT", fake);
        first.set_ownership_path(&ownership_path).unwrap();
        first.set_enabled(true, &lease_path).unwrap();
        first
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap();
        drop(first);

        let mut restarted = ExecutionOwner::new("btc-test", "KXBTC15M", Fake::default());
        restarted.set_ownership_path(&ownership_path).unwrap();
        assert_eq!(restarted.recovery_market_ticker(), Some("KXBTC15M-EXACT"));

        restarted.cleanup(&lease_path).unwrap();

        let ledger: super::OwnershipLedger =
            serde_json::from_str(&std::fs::read_to_string(ownership_path).unwrap()).unwrap();
        assert_eq!(ledger.market_ticker.as_deref(), Some("KXBTC15M-EXACT"));
        assert_eq!(ledger.pending_client_order_ids.len(), 1);
        assert_eq!(restarted.state.ambiguity, Ambiguity::CreateUnknown);
    }

    #[test]
    fn clean_flat_decision_retains_on_authority_for_a_later_opportunity() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_enabled(true, &lease_path).unwrap();

        let events = owner
            .apply_decision(&decision(1, TargetSide::Flat), &lease_path)
            .unwrap();

        assert!(events.is_empty());
        assert!(owner.state.enabled);
        assert_eq!(owner.state.runtime, RuntimeState::TradingOn);

        owner
            .apply_decision(&decision(2, TargetSide::Yes), &lease_path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 1);
    }

    #[test]
    fn accepted_cancel_does_not_release_lease_while_snapshot_still_shows_order() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                owned_orders: vec![resting_buy(Outcome::Yes)],
                open_orders_complete: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();
        assert_eq!(owner.gateway.cancels, 1);
        assert_eq!(owner.state.runtime, RuntimeState::StoppedWithPosition);
        assert!(
            owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
        );
    }

    #[test]
    fn visible_order_is_recancelled_after_an_ambiguous_cancel() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            view: ExchangeView {
                owned_orders: vec![resting_buy(Outcome::Yes)],
                open_orders_complete: true,
                ..Default::default()
            },
            next_cancel: Some(MutationResult::Ambiguous {
                operation: "cancel".to_owned(),
            }),
            ..Default::default()
        };
        let mut owner = ExecutionOwner::new("btc-test", "K", fake);
        owner.set_enabled(true, &path).unwrap();
        owner.set_enabled(false, &path).unwrap();
        assert_eq!(owner.gateway.cancels, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::CancelUnknown);

        owner.gateway.next_cancel = Some(MutationResult::Accepted {
            exchange_order_id: Some("exchange-resting".to_owned()),
            filled: QuantityCenticontracts::ZERO,
            remaining: QuantityCenticontracts::ZERO,
        });
        owner.cleanup(&path).unwrap();
        assert_eq!(owner.gateway.cancels, 2);
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
        assert_eq!(owner.state.runtime, RuntimeState::StoppedWithPosition);
    }

    #[test]
    fn unresolved_create_keeps_writer_lease_until_affirmative_resolution() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("lease");
        let fake = Fake {
            next: MutationResult::Ambiguous {
                operation: "create".to_owned(),
            },
            ..Default::default()
        };
        let mut first = ExecutionOwner::new("btc-first", "K", fake);
        first.set_enabled(true, &path).unwrap();
        first
            .apply_decision(&decision(1, TargetSide::Yes), &path)
            .unwrap();
        let pending = first.state.pending_client_order_id.clone().unwrap();
        first.set_enabled(false, &path).unwrap();
        assert_eq!(first.state.runtime, RuntimeState::StoppedWithPosition);

        let mut second = ExecutionOwner::new("btc-second", "K", Fake::default());
        let blocked = second.set_enabled(true, &path).unwrap();
        assert!(
            blocked
                .iter()
                .any(|event| matches!(event, OwnerEvent::LeaseUnavailable(_)))
        );
        assert!(!second.state.enabled);

        first.gateway.view.resolved_client_order_ids.push(pending);
        first.cleanup(&path).unwrap();
        assert_eq!(first.state.runtime, RuntimeState::ReadyOff);
        let acquired = second.set_enabled(true, &path).unwrap();
        assert!(
            acquired
                .iter()
                .any(|event| matches!(event, OwnerEvent::Reconciled))
        );
        assert!(second.state.enabled);
    }

    #[test]
    fn pending_cancel_identity_survives_owner_restart() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let ownership_path = directory.path().join("ownership.json");
        let fake = Fake {
            view: ExchangeView {
                owned_orders: vec![resting_buy(Outcome::Yes)],
                open_orders_complete: true,
                ..Default::default()
            },
            next_cancel: Some(MutationResult::Ambiguous {
                operation: "cancel".to_owned(),
            }),
            ..Default::default()
        };
        let mut first = ExecutionOwner::new("btc-test", "K", fake);
        first.set_ownership_path(&ownership_path).unwrap();
        first.set_enabled(true, &lease_path).unwrap();
        first.set_enabled(false, &lease_path).unwrap();
        let ledger: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&ownership_path).unwrap()).unwrap();
        assert_eq!(
            ledger["pending_cancel_exchange_order_ids"],
            serde_json::json!(["exchange-resting"])
        );

        let mut restarted = ExecutionOwner::new("btc-test", "K", Fake::default());
        restarted.set_ownership_path(ownership_path).unwrap();
        assert_eq!(restarted.state.ambiguity, Ambiguity::CancelUnknown);
        assert_eq!(
            restarted.state.pending_cancel_exchange_order_ids,
            vec!["exchange-resting".to_owned()]
        );
    }

    #[test]
    fn legacy_single_pending_create_is_migrated_on_load() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        std::fs::write(
            &ownership_path,
            r#"{"client_order_ids":["legacy"],"exchange_order_ids":[],"pending_client_order_id":"legacy","pending_cancel_exchange_order_ids":[]}"#,
        )
        .unwrap();
        let mut owner = ExecutionOwner::new("btc-test", "K", Fake::default());
        owner.set_ownership_path(ownership_path).unwrap();
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        assert_eq!(
            owner.state.pending_client_order_id.as_deref(),
            Some("legacy")
        );
        assert_eq!(owner.pending_create_ids, vec!["legacy".to_owned()]);
    }

    #[test]
    fn selected_three_replacement_owner_preserves_basis_replaces_exit_and_flips_only_after_flat() {
        let directory = tempdir().unwrap();
        let lease_path = directory.path().join("lease");
        let ownership_path = directory.path().join("ownership.json");

        let mut exact_ladder_owner = ExecutionOwner::new(
            "selected-three-exact-ladder",
            "KXBTC15M-EXACT-LADDER",
            Fake {
                next: MutationResult::Accepted {
                    exchange_order_id: Some("exchange-partial-entry".to_owned()),
                    filled: QuantityCenticontracts::from_decimal("0.50").unwrap(),
                    remaining: QuantityCenticontracts::ZERO,
                },
                ..Fake::default()
            },
        );
        exact_ladder_owner.quantity_step = QuantityCenticontracts::from_decimal("0.01").unwrap();
        exact_ladder_owner.available_balance = MoneyMicros::from_decimal("0.12").unwrap();
        exact_ladder_owner.state.enabled = true;
        exact_ladder_owner.state.runtime = RuntimeState::TradingOn;
        let exact_quantity = QuantityCenticontracts::from_decimal("0.75").unwrap();
        let exact_identity = StructuralLifecycleIdentity {
            contract_generation: 1,
            leg_id: 1,
            transition_id: 1,
            entry_basis: StructuralEntryBasis::KalshiLocal,
            entry_causal_cut_ns: 1,
        };
        let mut exact_ladder = structural_decision(
            1,
            TargetSide::Yes,
            exact_quantity,
            PriceMicros::from_decimal("0.20").unwrap(),
            exact_identity,
            "exact-walked-ladder",
        );
        let exact_candidate = exact_ladder.lifecycle.as_mut().unwrap();
        exact_candidate.entry_average_price = PriceMicros::from_decimal("0.133333").unwrap();
        exact_candidate.entry_notional = MoneyMicros::from_decimal("0.10").unwrap();
        exact_candidate.entry_fee = MoneyMicros::from_decimal("0.006").unwrap();
        exact_candidate.entry_balance_rounding_cost = MoneyMicros::from_decimal("0.004").unwrap();
        exact_candidate.expected_net = exact_candidate.computed_expected_net();
        exact_ladder.expected_net = exact_candidate.expected_net;
        let exact_events = exact_ladder_owner
            .apply_decision(&exact_ladder, &directory.path().join("exact-lease"))
            .unwrap();
        assert!(
            exact_events
                .iter()
                .any(|event| matches!(event, OwnerEvent::Created(_)))
        );
        assert_eq!(exact_ladder_owner.gateway.creates, 1);
        assert_eq!(
            exact_ladder_owner.gateway.requests[0].quantity, exact_quantity,
            "the exact walked ladder, not the worst limit, controls submitted quantity"
        );
        let partial_quantity = QuantityCenticontracts::from_decimal("0.50").unwrap();
        assert_eq!(
            exact_ladder_owner
                .state
                .owned_lifecycle
                .as_ref()
                .unwrap()
                .quantity,
            partial_quantity,
            "a terminal partial IOC must immediately narrow the owned lifecycle"
        );
        exact_ladder_owner.state.position.yes = partial_quantity;
        let authoritative_partial_basis = OwnedPositionBasis {
            side: TargetSide::Yes,
            quantity: partial_quantity,
            average_price: PriceMicros::from_decimal("0.18").unwrap(),
            entry_notional: MoneyMicros::from_decimal("0.09").unwrap(),
            entry_fee: MoneyMicros::from_decimal("0.005").unwrap(),
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: MoneyMicros::from_decimal("0.005").unwrap(),
            entry_debit: MoneyMicros::from_decimal("0.10").unwrap(),
            private_revision: 7,
        };
        exact_ladder_owner
            .sync_authoritative_fill_basis(Some(&authoritative_partial_basis), 8)
            .unwrap();
        let repaired_partial = exact_ladder_owner.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(repaired_partial.quantity, partial_quantity);
        assert_eq!(
            repaired_partial.entry_average_price,
            authoritative_partial_basis.average_price
        );
        assert_eq!(
            repaired_partial.entry_debit,
            authoritative_partial_basis.entry_debit
        );
        assert_eq!(repaired_partial.private_revision, 8);

        let quantity = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let entry_identity = StructuralLifecycleIdentity {
            contract_generation: 9,
            leg_id: 12,
            transition_id: 20,
            entry_basis: StructuralEntryBasis::KalshiAndExternal,
            entry_causal_cut_ns: 50_000,
        };
        let entry = structural_decision(
            1,
            TargetSide::Yes,
            quantity,
            PriceMicros::from_decimal("0.25").unwrap(),
            entry_identity,
            "structural-entry",
        );
        let mut owner = ExecutionOwner::new(
            "selected-three-replacement",
            "KXBTC15M-PROOF",
            Fake {
                view: ExchangeView {
                    yes_position: quantity,
                    open_orders_complete: true,
                    available_balance: Some(MoneyMicros::from_decimal("10.00").unwrap()),
                    ..Default::default()
                },
                cancel_removes_order: true,
                ..Default::default()
            },
        );
        owner.quantity_step = QuantityCenticontracts::from_decimal("0.01").unwrap();
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.state.enabled = true;
        owner.state.runtime = RuntimeState::TradingOn;
        owner.state.position.yes = quantity;
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(entry.lifecycle.as_ref().unwrap()));

        let basis = OwnedPositionBasis {
            side: TargetSide::Yes,
            quantity,
            average_price: PriceMicros::from_decimal("0.23").unwrap(),
            entry_notional: MoneyMicros::from_decimal("0.115").unwrap(),
            entry_fee: MoneyMicros::from_decimal("0.002").unwrap(),
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: MoneyMicros::from_decimal("0.003").unwrap(),
            entry_debit: MoneyMicros::from_decimal("0.12").unwrap(),
            private_revision: 41,
        };
        owner
            .sync_authoritative_fill_basis(Some(&basis), 42)
            .unwrap();

        let mut hold = structural_decision(
            2,
            TargetSide::Yes,
            quantity,
            PriceMicros::from_decimal("0.45").unwrap(),
            entry_identity,
            "structural-entry",
        );
        hold.reason = "owned_path:leg_intact_without_an_entry_signal".to_owned();
        hold.preferred_price = None;
        hold.observed_liquidation_limit = Some(PriceMicros::from_decimal("0.45").unwrap());
        hold.observed_liquidation_notional = Some(MoneyMicros::from_decimal("0.225").unwrap());
        hold.observed_liquidation_proceeds = Some(MoneyMicros::from_decimal("0.22").unwrap());
        let hold_events = owner.apply_decision(&hold, &lease_path).unwrap();
        assert_eq!(hold_events, vec![OwnerEvent::Reconciled]);
        assert_eq!(owner.gateway.creates, 0);
        assert_eq!(owner.gateway.sells, 0);
        let persisted = owner.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(persisted.private_revision, 42);
        assert_eq!(persisted.entry_average_price, basis.average_price);
        assert_eq!(persisted.entry_debit, basis.entry_debit);
        assert_eq!(
            persisted.peak_liquidation_notional,
            MoneyMicros::from_decimal("0.225").unwrap()
        );
        assert_eq!(
            persisted.peak_liquidation_proceeds,
            MoneyMicros::from_decimal("0.22").unwrap()
        );
        assert_eq!(
            persisted.peak_executable_bid,
            PriceMicros::from_decimal("0.45").unwrap()
        );
        drop(owner);

        let mut restarted = ExecutionOwner::new(
            "selected-three-replacement",
            "KXBTC15M-PROOF",
            Fake {
                view: ExchangeView {
                    yes_position: quantity,
                    open_orders_complete: true,
                    available_balance: Some(MoneyMicros::from_decimal("10.00").unwrap()),
                    ..Default::default()
                },
                cancel_removes_order: true,
                ..Default::default()
            },
        );
        restarted.quantity_step = QuantityCenticontracts::from_decimal("0.01").unwrap();
        restarted.set_ownership_path(&ownership_path).unwrap();
        restarted.sync_authoritative_exchange_view(restarted.gateway.view.clone());
        restarted.state.enabled = true;
        restarted.state.runtime = RuntimeState::TradingOn;
        let recovered = restarted.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(recovered.structural_identity, Some(entry_identity));
        assert_eq!(recovered.private_revision, 42);
        assert_eq!(recovered.entry_debit, basis.entry_debit);
        assert_eq!(restarted.state.position.yes, quantity);

        let resting_sell = OwnedOrder {
            bot_id: "selected-three-replacement".to_owned(),
            client_order_id: "old-resting-sell".to_owned(),
            exchange_order_id: Some("exchange-old-resting-sell".to_owned()),
            market_ticker: "KXBTC15M-PROOF".to_owned(),
            outcome: Outcome::Yes,
            action: OrderAction::Sell,
            price: PriceMicros::from_decimal("0.50").unwrap(),
            requested_quantity: quantity,
            filled_quantity: QuantityCenticontracts::ZERO,
            remaining_quantity: quantity,
            status: OrderStatus::Open,
            ambiguity: Ambiguity::None,
            intent_version: 2,
        };
        restarted.state.owned_orders = vec![resting_sell.clone()];
        restarted.gateway.view.owned_orders = vec![resting_sell];
        restarted.gateway.next = MutationResult::Accepted {
            exchange_order_id: Some("exchange-urgent-exit".to_owned()),
            filled: quantity,
            remaining: QuantityCenticontracts::ZERO,
        };
        let urgent = TargetDecision::flat_urgent_at_owned_limit(
            3,
            MoneyMicros::from_decimal("0.10").unwrap(),
            quantity,
            PriceMicros::from_decimal("0.44").unwrap(),
            "owned_path:structural_exhaustion",
        );
        restarted.apply_decision(&urgent, &lease_path).unwrap();
        assert_eq!(
            restarted.gateway.operations,
            vec!["cancel".to_owned(), "create:Sell".to_owned()]
        );
        assert_eq!(restarted.gateway.cancels, 1);
        assert_eq!(restarted.gateway.sells, 1);
        let exit_request = restarted.gateway.requests.last().unwrap();
        assert_eq!(
            exit_request.time_in_force,
            kalshi_runtime::OrderTimeInForce::ImmediateOrCancel
        );
        assert_eq!(
            exit_request.price,
            PriceMicros::from_decimal("0.44").unwrap()
        );
        assert_eq!(
            restarted
                .state
                .owned_orders
                .iter()
                .filter(|order| {
                    order.action == OrderAction::Sell && !order.remaining_quantity.is_zero()
                })
                .count(),
            0
        );

        restarted
            .resolve_ambiguity_from_view(restarted.gateway.view.clone())
            .unwrap();
        assert!(restarted.state.position.is_flat());
        assert!(restarted.state.owned_lifecycle.is_none());
        assert_eq!(restarted.state.ambiguity, Ambiguity::None);

        let replacement_identity = StructuralLifecycleIdentity {
            contract_generation: 9,
            leg_id: 13,
            transition_id: 21,
            entry_basis: StructuralEntryBasis::ExternalLead,
            entry_causal_cut_ns: 60_000,
        };
        restarted.gateway.next = MutationResult::Accepted {
            exchange_order_id: Some("exchange-new-no".to_owned()),
            filled: quantity,
            remaining: QuantityCenticontracts::ZERO,
        };
        let replacement = structural_decision(
            4,
            TargetSide::No,
            quantity,
            PriceMicros::from_decimal("0.30").unwrap(),
            replacement_identity,
            "newer-opposite-leg",
        );
        restarted.apply_decision(&replacement, &lease_path).unwrap();
        assert_eq!(
            restarted.gateway.operations,
            vec![
                "cancel".to_owned(),
                "create:Sell".to_owned(),
                "create:Buy".to_owned(),
            ]
        );
        let replacement_request = restarted.gateway.requests.last().unwrap();
        assert_eq!(replacement_request.outcome, Outcome::No);
        assert_eq!(replacement_request.action, OrderAction::Buy);
        assert!(replacement_identity.entry_causal_cut_ns > entry_identity.entry_causal_cut_ns);

        let mut recovered_order = resting_buy(Outcome::Yes);
        recovered_order.bot_id = "btc-latency-rescue".to_owned();
        recovered_order.market_ticker = "KXBTC15M-RESTART".to_owned();
        let mut restart_owner = ExecutionOwner::new(
            "btc-latency-rescue",
            "KXBTC15M-RESTART",
            Fake {
                view: ExchangeView {
                    yes_position: quantity,
                    owned_orders: vec![recovered_order],
                    open_orders_complete: true,
                    available_balance: Some(MoneyMicros::from_decimal("10.00").unwrap()),
                    ..Default::default()
                },
                next_cancel: Some(MutationResult::RateLimited {
                    code: "restart-rate-limit".to_owned(),
                }),
                cancel_removes_order: true,
                ..Fake::default()
            },
        );
        let first_restart = restart_owner
            .stabilize_restart_preserving_position(&directory.path().join("restart-lease"))
            .unwrap();
        assert!(first_restart.iter().any(|event| matches!(
            event,
            OwnerEvent::RateLimited { code, .. } if code == "restart-rate-limit"
        )));
        assert!(
            restart_owner.lease.is_none(),
            "an Off retry cannot retain the writer lease"
        );
        assert_eq!(restart_owner.state.position.yes, quantity);
        assert_eq!(restart_owner.gateway.sells, 0);
        assert!(
            restart_owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
        );

        restart_owner.mutation_retry_not_before = None;
        restart_owner.gateway.next_cancel = Some(MutationResult::Accepted {
            exchange_order_id: None,
            filled: QuantityCenticontracts::ZERO,
            remaining: QuantityCenticontracts::ZERO,
        });
        let second_restart = restart_owner
            .stabilize_restart_preserving_position(&directory.path().join("restart-lease"))
            .unwrap();
        assert!(
            second_restart
                .iter()
                .any(|event| matches!(event, OwnerEvent::Reconciled))
        );
        assert!(restart_owner.lease.is_none());
        assert_eq!(restart_owner.state.position.yes, quantity);
        assert_eq!(restart_owner.gateway.sells, 0);
        assert!(
            restart_owner
                .state
                .owned_orders
                .iter()
                .all(|order| order.remaining_quantity.is_zero())
        );
    }

    #[test]
    fn partial_reduction_keeps_the_residual_leg_structural_highwater_across_restart() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("residual-ownership.json");
        let original_quantity = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let residual_quantity = QuantityCenticontracts::from_decimal("0.40").unwrap();
        let identity = StructuralLifecycleIdentity {
            contract_generation: 7,
            leg_id: 9,
            transition_id: 11,
            entry_basis: StructuralEntryBasis::KalshiAndExternal,
            entry_causal_cut_ns: 13,
        };
        let entry = structural_decision(
            1,
            TargetSide::No,
            original_quantity,
            PriceMicros::from_decimal("0.22").unwrap(),
            identity,
            "residual-leg",
        );
        let mut owner = ExecutionOwner::new("residual-leg", "KXDOGE15M-PROOF", Fake::default());
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.state.position.no = residual_quantity;
        let mut lifecycle = OwnedLifecycle::from(entry.lifecycle.as_ref().unwrap());
        lifecycle.origin_liquidation_notional = MoneyMicros::from_decimal("0.24").unwrap();
        lifecycle.peak_liquidation_notional = MoneyMicros::from_decimal("0.48").unwrap();
        lifecycle.peak_liquidation_proceeds = MoneyMicros::from_decimal("0.47").unwrap();
        lifecycle.peak_executable_bid = PriceMicros::from_decimal("0.48").unwrap();
        lifecycle.owned_leg_has_progressed = true;
        owner.state.owned_lifecycle = Some(lifecycle);

        let basis = OwnedPositionBasis {
            side: TargetSide::No,
            quantity: residual_quantity,
            average_price: PriceMicros::from_decimal("0.22").unwrap(),
            entry_notional: MoneyMicros::from_decimal("0.088").unwrap(),
            entry_fee: MoneyMicros::from_decimal("0.002").unwrap(),
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: MoneyMicros::ZERO,
            entry_debit: MoneyMicros::from_decimal("0.09").unwrap(),
            private_revision: 17,
        };
        owner
            .sync_authoritative_fill_basis(Some(&basis), 18)
            .unwrap();

        let residual = owner.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(residual.quantity, residual_quantity);
        assert_eq!(residual.structural_identity, Some(identity));
        assert_eq!(
            residual.origin_liquidation_notional,
            MoneyMicros::from_decimal("0.096").unwrap()
        );
        assert_eq!(
            residual.peak_liquidation_notional,
            MoneyMicros::from_decimal("0.192").unwrap()
        );
        assert_eq!(
            residual.peak_executable_bid,
            PriceMicros::from_decimal("0.48").unwrap()
        );
        assert!(residual.owned_leg_has_progressed);
        assert_eq!(residual.peak_liquidation_proceeds, MoneyMicros::ZERO);

        drop(owner);
        let mut restarted = ExecutionOwner::new("residual-leg", "KXDOGE15M-PROOF", Fake::default());
        restarted.set_ownership_path(&ownership_path).unwrap();
        let recovered = restarted.state.owned_lifecycle.as_ref().unwrap();
        assert_eq!(recovered.quantity, residual_quantity);
        assert_eq!(recovered.structural_identity, Some(identity));
        assert_eq!(
            recovered.origin_liquidation_notional,
            MoneyMicros::from_decimal("0.096").unwrap()
        );
        assert_eq!(
            recovered.peak_liquidation_notional,
            MoneyMicros::from_decimal("0.192").unwrap()
        );
        assert!(recovered.owned_leg_has_progressed);
    }

    #[test]
    fn selected_three_d_create_intent_precedes_buy_and_unresolved_create_blocks_retry() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let intent_path = directory.path().join("ownership-intent.json");
        let lease_path = directory.path().join("writer.lease");
        let fake = Fake {
            expected_intent_path: Some(intent_path.clone()),
            hide_accepted_from_reconcile: true,
            ..Fake::default()
        };
        let mut owner = ExecutionOwner::new("btc-latency-rescue", "KXBTC15M-EXACT", fake);
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.set_enabled(true, &lease_path).unwrap();

        owner
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap();
        assert_eq!(owner.gateway.creates, 1);
        assert_eq!(owner.state.ambiguity, Ambiguity::CreateUnknown);
        owner
            .apply_decision(&decision(2, TargetSide::No), &lease_path)
            .unwrap();
        assert_eq!(
            owner.gateway.creates, 1,
            "unresolved create must block another create"
        );

        let resolved = owner.gateway.requests[0].client_order_id.clone();
        let mut view = ExchangeView {
            open_orders_complete: true,
            ..ExchangeView::default()
        };
        view.resolved_client_order_ids.push(resolved);
        assert!(owner.resolve_ambiguity_from_view(view).unwrap());
        assert_eq!(owner.state.ambiguity, Ambiguity::None);

        let replacement = "btc-latency-rescue-0123456789-1234abcd-0000000002";
        owner.record_pending_create(replacement).unwrap();
        let intent: super::CreateIntentLedger =
            serde_json::from_str(&std::fs::read_to_string(&intent_path).unwrap()).unwrap();
        assert_eq!(intent.pending_client_order_ids, [replacement]);
        assert_eq!(intent.market_ticker.as_deref(), Some("KXBTC15M-EXACT"));
        owner.clear_pending_create(replacement).unwrap();
        owner.finish_selected_shutdown(std::time::Duration::from_millis(250), &lease_path);
        let cleared: super::CreateIntentLedger =
            serde_json::from_str(&std::fs::read_to_string(intent_path).unwrap()).unwrap();
        assert!(cleared.pending_client_order_ids.is_empty());
        assert!(cleared.market_ticker.is_none());
    }

    #[test]
    fn selected_three_d_failed_intent_commit_cannot_create_or_leave_a_lifecycle() {
        let directory = tempdir().unwrap();
        let blocked_parent = directory.path().join("blocked-parent");
        std::fs::write(&blocked_parent, b"not a directory").unwrap();
        let ownership_path = blocked_parent.join("ownership.json");
        let lease_path = directory.path().join("writer.lease");
        let mut owner =
            ExecutionOwner::new("btc-latency-rescue", "KXBTC15M-EXACT", Fake::default());
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.set_enabled(true, &lease_path).unwrap();
        let error = owner
            .apply_decision(&decision(1, TargetSide::Yes), &lease_path)
            .unwrap_err();
        assert!(error.to_string().contains("create intent commit failed"));
        assert_eq!(owner.gateway.creates, 0);
        assert!(owner.state.owned_lifecycle.is_none());
        assert_eq!(owner.state.ambiguity, Ambiguity::None);
    }

    #[test]
    fn selected_three_d_crash_intent_and_legacy_migration_reconcile_exact_ticker() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let intent_path = directory.path().join("ownership-intent.json");
        let old_ticker = "KXBTC15M-OLD-EXACT";
        let pending = "btc-latency-rescue-0123456789-1234abcd-0000000001";
        let legacy = super::OwnershipLedger {
            pending_client_order_ids: vec![pending.to_owned()],
            market_ticker: Some(old_ticker.to_owned()),
            ..super::OwnershipLedger::default()
        };
        std::fs::write(&ownership_path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let fake = Fake {
            view: ExchangeView {
                resolved_client_order_ids: vec![pending.to_owned()],
                open_orders_complete: true,
                ..ExchangeView::default()
            },
            ..Fake::default()
        };
        let mut restarted = ExecutionOwner::new("btc-latency-rescue", "KXBTC15M-SUCCESSOR", fake);
        restarted.set_ownership_path(&ownership_path).unwrap();
        assert_eq!(restarted.recovery_market_ticker(), Some(old_ticker));
        assert_eq!(restarted.state.ambiguity, Ambiguity::CreateUnknown);
        assert!(
            !intent_path.exists(),
            "migration must wait for writer authority"
        );

        let lease_path = directory.path().join("writer.lease");
        restarted.ticker = old_ticker.to_owned();
        restarted.set_enabled(true, &lease_path).unwrap();
        assert_eq!(restarted.state.ambiguity, Ambiguity::None);
        assert!(restarted.state.enabled);
        restarted.set_enabled(false, &lease_path).unwrap();
        let migrated: super::CreateIntentLedger =
            serde_json::from_str(&std::fs::read_to_string(intent_path).unwrap()).unwrap();
        assert!(migrated.pending_client_order_ids.is_empty());
        assert!(migrated.market_ticker.is_none());
    }

    #[test]
    fn selected_three_d_reduce_create_is_precommitted_and_cancel_is_memory_only() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let intent_path = directory.path().join("ownership-intent.json");
        let fake = Fake {
            expected_intent_path: Some(intent_path),
            ..Fake::default()
        };
        let mut owner = ExecutionOwner::new("doge-aggressive-extremum", "KXDOGE15M-EXACT", fake);
        owner.set_ownership_path(&ownership_path).unwrap();
        owner.state.position.yes = QuantityCenticontracts::from_decimal("1").unwrap();
        let mut events = Vec::new();
        owner.flatten(
            Outcome::Yes,
            None,
            &mut events,
            false,
            Some(PriceMicros::from_decimal("0.40").unwrap()),
            bot_domain::ExitTimeInForce::ImmediateOrCancel,
        );
        assert_eq!(owner.gateway.sells, 1);
        assert!(!owner.gateway.requests[0].reduce_only);

        let cancel_order = OwnedOrder {
            bot_id: "doge-aggressive-extremum".to_owned(),
            client_order_id: "cancel-memory-only".to_owned(),
            exchange_order_id: Some("exchange-memory-only".to_owned()),
            market_ticker: "KXDOGE15M-EXACT".to_owned(),
            outcome: Outcome::Yes,
            action: OrderAction::Sell,
            price: PriceMicros::from_decimal("0.40").unwrap(),
            requested_quantity: QuantityCenticontracts::from_decimal("1").unwrap(),
            filled_quantity: QuantityCenticontracts::ZERO,
            remaining_quantity: QuantityCenticontracts::from_decimal("1").unwrap(),
            status: OrderStatus::Open,
            ambiguity: Ambiguity::None,
            intent_version: 1,
        };
        owner.record_pending_cancel(&cancel_order).unwrap();
        assert_eq!(
            owner.state.pending_cancel_exchange_order_ids,
            ["exchange-memory-only"]
        );
        assert!(
            !ownership_path.exists(),
            "selected cancel must not revive the combined ledger"
        );
    }

    #[test]
    fn selected_three_d_continuity_is_latest_only_bounded_and_non_authoritative() {
        let directory = tempdir().unwrap();
        let ownership_path = directory.path().join("ownership.json");
        let continuity_path = directory.path().join("ownership-continuity.json");
        let mut owner =
            ExecutionOwner::new("sol-flow-exhaustion", "KXSOL15M-EXACT", Fake::default());
        owner.set_ownership_path(&ownership_path).unwrap();
        let quantity = QuantityCenticontracts::from_decimal("1").unwrap();
        let identity = StructuralLifecycleIdentity {
            contract_generation: 1,
            leg_id: 2,
            transition_id: 3,
            entry_basis: StructuralEntryBasis::KalshiLocal,
            entry_causal_cut_ns: 4,
        };
        let entry = structural_decision(
            1,
            TargetSide::Yes,
            quantity,
            PriceMicros::from_decimal("0.20").unwrap(),
            identity,
            "continuity-latest",
        );
        owner.state.owned_lifecycle = Some(OwnedLifecycle::from(entry.lifecycle.as_ref().unwrap()));
        for raw in 21..=49 {
            let lifecycle = owner.state.owned_lifecycle.as_mut().unwrap();
            lifecycle.peak_executable_bid = PriceMicros::from_decimal(&format!("0.{raw}")).unwrap();
            lifecycle.owned_leg_has_progressed = true;
            owner.persist_lifecycle().unwrap();
        }
        owner.finish_selected_shutdown(
            std::time::Duration::from_millis(250),
            &directory.path().join("writer.lease"),
        );
        assert!(owner.continuity_writer.is_none());
        assert!(owner.selected_persistence_finalized);
        owner.finish_selected_shutdown(
            std::time::Duration::from_millis(250),
            &directory.path().join("writer.lease"),
        );
        assert!(owner.continuity_writer.is_none());
        let persisted: super::ContinuitySnapshot =
            serde_json::from_str(&std::fs::read_to_string(&continuity_path).unwrap()).unwrap();
        assert_eq!(
            persisted.owned_lifecycle.unwrap().peak_executable_bid,
            PriceMicros::from_decimal("0.49").unwrap()
        );

        let bad_parent = directory.path().join("not-a-directory");
        std::fs::write(&bad_parent, b"file").unwrap();
        owner.continuity_writer = Some(
            super::ContinuityWriter::start(
                bad_parent.join("continuity.json"),
                "failure-proof".to_owned(),
            )
            .unwrap(),
        );
        let runtime_before = owner.state.runtime;
        owner.publish_selected_continuity();
        let _ = owner
            .continuity_writer
            .as_ref()
            .unwrap()
            .flush(std::time::Duration::from_millis(250));
        owner.refresh_continuity_status();
        assert!(owner.state.continuity_degraded);
        assert_eq!(owner.state.runtime, runtime_before);
    }
}
