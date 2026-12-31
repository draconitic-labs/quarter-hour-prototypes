use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bot_domain::{
    AllocationMode, AllocationSettings, BotProfile, CausalMarketState, Environment, MoneyMicros,
    PercentMicros, QuantityRounding, SourceSnapshot, SourceStatus, SourceValue, UiSnapshot,
    is_selected_leg_profile,
};
use execution_owner::{
    CreateRequest, ExchangeView, ExecutionOwner, Gateway, MutationResult, OwnerEvent,
};
use futures_util::{SinkExt, StreamExt};
use kalshi_runtime::{
    BookApply, BookReconciler, CredentialConfig, CredentialMaterial, EnvironmentEndpoints,
    ExchangeFill, ExchangeOrder, ExchangePosition, FractionalCapability, KalshiEvent,
    KalshiRestClient, KalshiSubscription, MarketDefinition, OrderTimeInForce, RestError,
    connect_authenticated, discover_active_market, discover_successor_market,
    liquidity_fee_schedule_from_metadata, orderbook_snapshot_request, parse_balance, parse_fills,
    parse_orders, parse_position, parse_snapshot_for_ticker, reconcile_account,
};
use market_data::{
    LatestSlot, MAX_ORDERED_EVENTS_PER_PROFILE, PrivateEvent, SourceSupervisor, coinbase, kraken,
    solana_rpc,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::btc_source_mesh;
use crate::production_runtime::{ProductionDesktopRuntime, ProductionRuntimeInput};
use crate::projection;

macro_rules! record_unselected {
    ($session:expr, $events:expr $(,)?) => {
        if !$session.is_selected_profile() {
            $session.record($events);
        }
    };
}

pub(crate) const PRIVATE_STREAM_RECONNECTING: &str =
    "authenticated private Kalshi stream unavailable; reconnecting";
pub(crate) const PRIVATE_RECONCILIATION_UNAVAILABLE: &str =
    "authenticated private account reconciliation unavailable";
pub(crate) const PRIVATE_EVENT_RECONCILING: &str =
    "private account event received; awaiting REST reconciliation";
const PRIVATE_EVENT_RECONCILIATION_TIMED_OUT: &str = "private account event reconciliation timed out; trading stopped until a matching account view arrives";
const PRIVATE_EVENT_QUEUE_OVERFLOW: &str =
    "private account event queue overflowed; authoritative REST reconciliation required";
const ORDERED_PUBLIC_EVENT_QUEUE_OVERFLOW: &str =
    "ordered public event queue overflowed; current contract generation is invalid";
const PRODUCTION_RUNTIME_FAULT_PREFIX: &str = "production runtime failed: ";
const EXECUTION_OWNER_FAULT_PREFIX: &str = "execution owner failed: ";
const MAX_SELECTED_OWNER_COMMANDS: usize = 64;

#[derive(Debug, Clone)]
struct SelectedOwnerCommand {
    enqueued_at_ns: u64,
    decision_at_ns: u64,
    transition: strategies::executable_leg::LegTransition,
    decision: bot_domain::TargetDecision,
}

#[derive(Debug, Clone)]
struct ObservedExchangeView {
    exchange: ExchangeView,
    owned_fill_basis: Option<bot_domain::OwnedPositionBasis>,
    portfolio_value: MoneyMicros,
    account_position: ExchangePosition,
    observed_event_ids: BTreeSet<String>,
    requested_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExpectedPrivateEvent {
    Identity(String),
    Position(bot_domain::QuantityCenticontracts),
    Unverifiable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PrivateEventExpectation {
    generation: u64,
    evidence: ExpectedPrivateEvent,
}

impl ObservedExchangeView {
    fn reflects(&self, expectation: &PrivateEventExpectation) -> bool {
        match &expectation.evidence {
            ExpectedPrivateEvent::Identity(identity) => self.observed_event_ids.contains(identity),
            ExpectedPrivateEvent::Position(expected) => {
                let observed = self
                    .account_position
                    .yes
                    .raw()
                    .saturating_sub(self.account_position.no.raw());
                observed == expected.raw()
            }
            ExpectedPrivateEvent::Unverifiable => false,
        }
    }
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("profile error: {0}")]
    Profile(#[from] bot_domain::profile::ProfileError),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("exact funds value is invalid: {0}")]
    Funds(#[from] bot_domain::fixed::DecimalError),
    #[error("runtime is not ready: {0}")]
    Runtime(String),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RuntimeSettings {
    #[serde(default)]
    allocation_mode: AllocationMode,
    preferred_order_funds: String,
    #[serde(default = "default_order_percent")]
    preferred_order_percent: String,
    #[serde(default)]
    quantity_rounding: QuantityRounding,
}

pub struct RestGateway {
    pub(crate) client: std::sync::Arc<KalshiRestClient>,
    fake: bool,
    mutations_allowed: bool,
    position: ExchangeView,
    portfolio_value: MoneyMicros,
    known_exchange_order_ids: Arc<Mutex<Vec<String>>>,
    market_close_time_ms: Option<i64>,
    terminal_tickers: BTreeSet<String>,
    mutation_latencies_us: VecDeque<u64>,
    mutation_max_us: u64,
    cancel_latencies_us: VecDeque<u64>,
    sell_latencies_us: VecDeque<u64>,
}

impl RestGateway {
    #[must_use]
    pub fn new(client: KalshiRestClient, fake: bool) -> Self {
        Self::with_mutation_authority(client, fake, true)
    }

    #[must_use]
    fn read_only(client: KalshiRestClient) -> Self {
        Self::with_mutation_authority(client, false, false)
    }

    fn with_mutation_authority(
        client: KalshiRestClient,
        fake: bool,
        mutations_allowed: bool,
    ) -> Self {
        Self {
            client: std::sync::Arc::new(client),
            fake,
            mutations_allowed,
            position: ExchangeView {
                yes_position: bot_domain::QuantityCenticontracts::ZERO,
                no_position: bot_domain::QuantityCenticontracts::ZERO,
                owned_orders: Vec::new(),
                unowned_position_conflict: false,
                available_balance: fake
                    .then(|| MoneyMicros::from_decimal("100.00").expect("constant fake balance")),
                resolved_client_order_ids: Vec::new(),
                open_orders_complete: true,
                last_fill: None,
            },
            portfolio_value: MoneyMicros::ZERO,
            known_exchange_order_ids: Arc::new(Mutex::new(Vec::new())),
            market_close_time_ms: None,
            terminal_tickers: BTreeSet::new(),
            mutation_latencies_us: VecDeque::with_capacity(128),
            mutation_max_us: 0,
            cancel_latencies_us: VecDeque::with_capacity(128),
            sell_latencies_us: VecDeque::with_capacity(128),
        }
    }

    pub fn refresh(&mut self, bot_id: &str, ticker: &str) -> Result<ExchangeView, String> {
        if self.fake {
            return Ok(self.position.clone());
        }
        let known_exchange_order_ids = self.known_exchange_order_ids();
        let mut observed = fetch_exchange_view(
            self.client.clone(),
            bot_id,
            ticker,
            &known_exchange_order_ids,
        )?;
        let has_position =
            !observed.account_position.yes.is_zero() || !observed.account_position.no.is_zero();
        let close_reached = self
            .market_close_time_ms
            .is_some_and(|close_time_ms| wall_clock_ms() >= close_time_ms);
        if has_position
            && close_reached
            && (self.terminal_tickers.contains(ticker)
                || run_async(self.client.get_market(ticker))
                    .ok()
                    .is_some_and(|market| market_response_is_terminal(&market, ticker)))
            && observed.exchange.owned_orders.is_empty()
        {
            self.terminal_tickers.insert(ticker.to_owned());
            settle_terminal_exchange_view(&mut observed.exchange);
        }
        self.portfolio_value = observed.portfolio_value;
        self.position = observed.exchange;
        Ok(self.position.clone())
    }

    fn set_market_close_time(&mut self, close_time_ms: Option<i64>) {
        self.market_close_time_ms = close_time_ms;
    }

    fn is_terminal_ticker(&self, ticker: &str) -> bool {
        self.terminal_tickers.contains(ticker)
    }

    fn confirmed_terminal_recovery(
        &mut self,
        bot_id: &str,
        ticker: &str,
    ) -> Result<Option<ExchangeView>, String> {
        let known_exchange_order_ids = self.known_exchange_order_ids();
        let mut observed = fetch_exchange_view(
            self.client.clone(),
            bot_id,
            ticker,
            &known_exchange_order_ids,
        )?;
        let market =
            run_async(self.client.get_market(ticker)).map_err(|error| error.to_string())?;
        if !market_response_is_terminal(&market, ticker)
            || !observed.exchange.owned_orders.is_empty()
        {
            return Ok(None);
        }
        settle_terminal_exchange_view(&mut observed.exchange);
        self.terminal_tickers.insert(ticker.to_owned());
        self.portfolio_value = observed.portfolio_value;
        self.position = observed.exchange.clone();
        Ok(Some(observed.exchange))
    }

    fn known_exchange_order_ids(&self) -> Vec<String> {
        self.known_exchange_order_ids
            .lock()
            .map_or_else(|_| Vec::new(), |ids| ids.clone())
    }

    fn known_exchange_order_ids_handle(&self) -> Arc<Mutex<Vec<String>>> {
        self.known_exchange_order_ids.clone()
    }

    fn remember_exchange_order_id(&self, exchange_order_id: &str) {
        if let Ok(mut ids) = self.known_exchange_order_ids.lock()
            && !ids.iter().any(|known| known == exchange_order_id)
        {
            ids.push(exchange_order_id.to_owned());
        }
    }

    fn record_mutation_latency(&mut self, elapsed: Duration) {
        let latency_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        record_latency_sample(&mut self.mutation_latencies_us, latency_us);
        self.mutation_max_us = self.mutation_max_us.max(latency_us);
    }

    fn record_create_latency(&mut self, action: bot_domain::OrderAction, elapsed: Duration) {
        self.record_mutation_latency(elapsed);
        if action == bot_domain::OrderAction::Sell {
            let latency_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
            record_latency_sample(&mut self.sell_latencies_us, latency_us);
        }
    }

    fn record_cancel_latency(&mut self, elapsed: Duration) {
        self.record_mutation_latency(elapsed);
        let latency_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        record_latency_sample(&mut self.cancel_latencies_us, latency_us);
    }

    fn mutation_p99_us(&self) -> u64 {
        latency_p99_us(&self.mutation_latencies_us)
    }

    fn cancel_p99_us(&self) -> u64 {
        latency_p99_us(&self.cancel_latencies_us)
    }

    fn sell_p99_us(&self) -> u64 {
        latency_p99_us(&self.sell_latencies_us)
    }
}

fn market_response_is_terminal(value: &Value, expected_ticker: &str) -> bool {
    let market = value.get("market").unwrap_or(value);
    market.get("ticker").and_then(Value::as_str) == Some(expected_ticker)
        && matches!(
            market.get("status").and_then(Value::as_str),
            Some("finalized" | "settled")
        )
        && matches!(
            market.get("result").and_then(Value::as_str),
            Some("yes" | "no")
        )
}

const fn effective_order_time_in_force(request: &CreateRequest) -> OrderTimeInForce {
    request.time_in_force
}

fn settle_terminal_exchange_view(view: &mut ExchangeView) {
    view.yes_position = bot_domain::QuantityCenticontracts::ZERO;
    view.no_position = bot_domain::QuantityCenticontracts::ZERO;
    view.unowned_position_conflict = false;
}

fn fetch_exchange_view(
    client: Arc<KalshiRestClient>,
    bot_id: &str,
    ticker: &str,
    known_exchange_order_ids: &[String],
) -> Result<ObservedExchangeView, String> {
    run_async(fetch_exchange_view_async(
        client,
        bot_id.to_owned(),
        ticker.to_owned(),
        known_exchange_order_ids.to_vec(),
    ))
}

async fn fetch_exchange_view_async(
    client: Arc<KalshiRestClient>,
    bot_id: String,
    ticker: String,
    known_exchange_order_ids: Vec<String>,
) -> Result<ObservedExchangeView, String> {
    let mut rate_limit_attempt = 0_u32;
    let response = loop {
        let result = tokio::try_join!(
            client.get_balance(),
            client.get_orders(Some(&ticker)),
            client.get_fills(Some(&ticker)),
            client.get_positions(Some(&ticker)),
        );
        match result {
            Ok(response) => break response,
            Err(RestError::Exchange {
                class: kalshi_runtime::HttpClass::RateLimited,
                ..
            }) if rate_limit_attempt < 3 => {
                let delay_ms = 250_u64 << rate_limit_attempt;
                rate_limit_attempt += 1;
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(error) => return Err(error.to_string()),
        }
    };
    let (balance, orders_value, fills_value, positions_value) = response;
    let orders: Vec<ExchangeOrder> =
        parse_orders(&orders_value).map_err(|error| error.to_string())?;
    let fills: Vec<ExchangeFill> = parse_fills(&fills_value).map_err(|error| error.to_string())?;
    let position: ExchangePosition =
        parse_position(&positions_value, &ticker).map_err(|error| error.to_string())?;
    let (available_balance, portfolio_value) =
        parse_balance(&balance).map_err(|error| error.to_string())?;
    let reconciliation = reconcile_account(
        &bot_id,
        &ticker,
        available_balance,
        portfolio_value,
        &orders,
        &fills,
        &position,
        &known_exchange_order_ids,
    );
    let resolved_client_order_ids = orders
        .iter()
        .filter(|order| {
            bot_domain::ClientOrderId::value_is_owned_by(&order.client_order_id, &bot_id)
                || order
                    .exchange_order_id
                    .as_ref()
                    .is_some_and(|id| known_exchange_order_ids.iter().any(|known| known == id))
        })
        .map(|order| order.client_order_id.clone())
        .chain(fills.iter().filter_map(|fill| fill.client_order_id.clone()))
        .filter(|client_id| bot_domain::ClientOrderId::value_is_owned_by(client_id, &bot_id))
        .collect();
    let observed_event_ids = orders
        .iter()
        .flat_map(|order| {
            [
                Some(order.client_order_id.clone()),
                order.exchange_order_id.clone(),
            ]
        })
        .chain(fills.iter().flat_map(|fill| {
            [
                Some(fill.fill_id.clone()),
                Some(fill.trade_id.clone()),
                fill.client_order_id.clone(),
                fill.exchange_order_id.clone(),
            ]
        }))
        .flatten()
        .collect();
    Ok(ObservedExchangeView {
        exchange: ExchangeView {
            yes_position: reconciliation.owned_filled_yes,
            no_position: reconciliation.owned_filled_no,
            owned_orders: reconciliation.account.owned_orders,
            unowned_position_conflict: reconciliation.account.unowned_position_conflict,
            available_balance: Some(reconciliation.account.available_balance),
            resolved_client_order_ids,
            open_orders_complete: true,
            last_fill: reconciliation.account.last_fill,
        },
        owned_fill_basis: reconciliation.owned_fill_basis,
        portfolio_value: reconciliation.account.portfolio_value,
        account_position: position,
        observed_event_ids,
        requested_generation: 0,
    })
}

impl Gateway for RestGateway {
    fn set_known_exchange_order_ids(&mut self, ids: &[String]) {
        if let Ok(mut known) = self.known_exchange_order_ids.lock() {
            *known = ids.to_vec();
        }
    }

    fn create(&mut self, request: CreateRequest) -> MutationResult {
        if !self.mutations_allowed {
            return MutationResult::DefinitiveRejected {
                code: "read_only_gateway_denied_create".to_owned(),
            };
        }
        if self.fake {
            let exchange_order_id = format!("fake-{}", request.client_order_id);
            let current = match request.outcome {
                bot_domain::Outcome::Yes => self.position.yes_position,
                bot_domain::Outcome::No => self.position.no_position,
            };
            let next = match request.action {
                bot_domain::OrderAction::Buy => current + request.quantity,
                bot_domain::OrderAction::Sell => bot_domain::QuantityCenticontracts::from_raw(
                    current.raw().saturating_sub(request.quantity.raw()).max(0),
                ),
            };
            match request.outcome {
                bot_domain::Outcome::Yes => self.position.yes_position = next,
                bot_domain::Outcome::No => self.position.no_position = next,
            }
            if !self
                .position
                .resolved_client_order_ids
                .iter()
                .any(|known| known == &request.client_order_id)
            {
                self.position
                    .resolved_client_order_ids
                    .push(request.client_order_id.clone());
            }
            return MutationResult::Accepted {
                exchange_order_id: Some(exchange_order_id),
                filled: request.quantity,
                remaining: bot_domain::QuantityCenticontracts::ZERO,
            };
        }
        let time_in_force = effective_order_time_in_force(&request);
        let mutation_started = Instant::now();
        let result = run_async(self.client.create_order(
            &request.ticker,
            &request.client_order_id,
            request.outcome,
            if request.action == bot_domain::OrderAction::Buy {
                "buy"
            } else {
                "sell"
            },
            request.price,
            request.quantity,
            time_in_force,
            request.reduce_only,
        ));
        self.record_create_latency(request.action, mutation_started.elapsed());
        match result {
            Ok(value) => {
                let Some(exchange_order_id) = value
                    .get("order_id")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        value
                            .get("order")
                            .and_then(|order| order.get("order_id"))
                            .and_then(Value::as_str)
                    })
                    .map(ToOwned::to_owned)
                else {
                    return MutationResult::Ambiguous {
                        operation:
                            "create response omitted required order_id; reconciliation required"
                                .to_owned(),
                    };
                };
                self.remember_exchange_order_id(&exchange_order_id);
                let Some(filled) = quantity_field(&value, "fill_count").or_else(|| {
                    value.get("order").and_then(|order| {
                        quantity_field(order, "fill_count_fp")
                            .or_else(|| quantity_field(order, "fill_count"))
                    })
                }) else {
                    return MutationResult::Ambiguous {
                        operation:
                            "create response omitted required fill_count; reconciliation required"
                                .to_owned(),
                    };
                };
                let Some(remaining) = quantity_field(&value, "remaining_count").or_else(|| {
                    value.get("order").and_then(|order| {
                        quantity_field(order, "remaining_count_fp")
                            .or_else(|| quantity_field(order, "remaining_count"))
                    })
                }) else {
                    return MutationResult::Ambiguous {
                        operation: "create response omitted required remaining_count; reconciliation required"
                            .to_owned(),
                    };
                };
                MutationResult::Accepted {
                    exchange_order_id: Some(exchange_order_id),
                    filled,
                    remaining,
                }
            }
            Err(error) => {
                let terminal_conflict = matches!(
                    &error,
                    RestError::Exchange {
                        class: kalshi_runtime::HttpClass::Conflict
                            | kalshi_runtime::HttpClass::NotFound,
                        code,
                        ..
                    } if matches!(code.as_str(), "market_closed" | "market_not_found")
                ) && run_async(self.client.get_market(&request.ticker))
                    .ok()
                    .is_some_and(|market| market_response_is_terminal(&market, &request.ticker));
                if terminal_conflict {
                    self.terminal_tickers.insert(request.ticker);
                    MutationResult::DefinitiveRejected {
                        code: "market_finalized".to_owned(),
                    }
                } else {
                    mutation_result_from_error(error)
                }
            }
        }
    }
    fn cancel(&mut self, order: &bot_domain::OwnedOrder) -> MutationResult {
        if !self.mutations_allowed {
            return MutationResult::DefinitiveRejected {
                code: "read_only_gateway_denied_cancel".to_owned(),
            };
        }
        if self.fake {
            return MutationResult::Accepted {
                exchange_order_id: order.exchange_order_id.clone(),
                filled: bot_domain::QuantityCenticontracts::ZERO,
                remaining: bot_domain::QuantityCenticontracts::ZERO,
            };
        }
        let Some(id) = &order.exchange_order_id else {
            return MutationResult::DefinitiveRejected {
                code: "missing_exchange_order_id".to_owned(),
            };
        };
        let mutation_started = Instant::now();
        let result = run_async(self.client.cancel_order(id));
        self.record_cancel_latency(mutation_started.elapsed());
        match result {
            Ok(_) => MutationResult::Accepted {
                exchange_order_id: Some(id.clone()),
                filled: bot_domain::QuantityCenticontracts::ZERO,
                remaining: bot_domain::QuantityCenticontracts::ZERO,
            },
            Err(error) => match error {
                RestError::Exchange {
                    class: kalshi_runtime::HttpClass::DefinitiveRejection,
                    code,
                    ..
                } => MutationResult::DefinitiveRejected { code },
                RestError::Exchange {
                    class: kalshi_runtime::HttpClass::NotFound,
                    code,
                    ..
                } => MutationResult::Conflict { code },
                RestError::Exchange {
                    class: kalshi_runtime::HttpClass::RateLimited,
                    code,
                    ..
                } => MutationResult::RateLimited { code },
                RestError::Exchange { code, .. } => MutationResult::Ambiguous {
                    operation: format!("cancel exchange state unknown: {code}"),
                },
                other => MutationResult::Ambiguous {
                    operation: format!("cancel: {other}"),
                },
            },
        }
    }
    fn reconcile(&mut self, bot_id: &str, ticker: &str) -> Result<ExchangeView, String> {
        self.refresh(bot_id, ticker)
    }
}

fn mutation_result_from_error(error: RestError) -> MutationResult {
    match error {
        RestError::Exchange {
            class: kalshi_runtime::HttpClass::DefinitiveRejection,
            code,
            ..
        } => MutationResult::DefinitiveRejected { code },
        RestError::Exchange {
            class: kalshi_runtime::HttpClass::Conflict | kalshi_runtime::HttpClass::NotFound,
            code,
            ..
        } => MutationResult::Conflict { code },
        RestError::Exchange {
            class: kalshi_runtime::HttpClass::RateLimited,
            code,
            ..
        } => MutationResult::RateLimited { code },
        other => MutationResult::Ambiguous {
            operation: format!("create: {other}"),
        },
    }
}

fn quantity_field(value: &Value, field: &str) -> Option<bot_domain::QuantityCenticontracts> {
    let raw = value.get(field)?;
    let text = raw
        .as_str()
        .map_or_else(|| raw.to_string(), ToOwned::to_owned);
    bot_domain::QuantityCenticontracts::from_decimal(&text)
        .ok()
        .filter(|quantity| quantity.raw() >= 0)
}

#[allow(clippy::struct_excessive_bools)]
pub struct Session {
    pub profile: BotProfile,
    pub allocation: AllocationSettings,
    pub market: CausalMarketState,
    pub owner: ExecutionOwner<RestGateway>,
    pub production: ProductionDesktopRuntime,
    pub ui: UiSnapshot,
    pub events: VecDeque<String>,
    pub credentials_ready: bool,
    pub private_stream_ready: bool,
    pub last_public_refresh_ns: u64,
    pub decision: bot_domain::TargetDecision,
    pub decision_at_ns: u64,
    pub decision_sequence: u64,
    pub last_evaluated_state_version: u64,
    pub evaluation_latencies_us: VecDeque<u64>,
    source_admission_latencies_us: VecDeque<u64>,
    source_admission_max_us: u64,
    ordered_state_update_latencies_us: VecDeque<u64>,
    ordered_state_update_max_us: u64,
    poll_path_latencies_us: VecDeque<u64>,
    poll_path_max_us: u64,
    owner_apply_latencies_us: VecDeque<u64>,
    owner_apply_max_us: u64,
    selected_owner_commands: VecDeque<SelectedOwnerCommand>,
    selected_rate_limited_retry: Option<(Instant, strategies::executable_leg::LegTransition)>,
    selected_owner_queue_latencies_us: VecDeque<u64>,
    selected_owner_queue_peak: u64,
    private_reconciliation_latencies_us: VecDeque<u64>,
    private_reconciliation_max_us: u64,
    private_event_admission_latencies_us: VecDeque<u64>,
    private_event_admission_max_us: u64,
    ordered_public_events_admitted: u64,
    ordered_public_queue_peak: u64,
    pub source_supervisor: Arc<Mutex<SourceSupervisor>>,
    ordered_public_events: Vec<SourceSnapshot>,
    ordered_public_failed: bool,
    selected_ordered_recovery_pending: bool,
    account_view: Arc<LatestSlot<ObservedExchangeView>>,
    pub account_view_version: u64,
    pub private_refresh_signal: Arc<AtomicBool>,
    pub private_connection: Arc<AtomicBool>,
    pub private_failure: Arc<LatestSlot<String>>,
    pub private_failure_version: u64,
    pub private_reconcile_ok: Arc<AtomicBool>,
    pub private_reconciled_at_ns: Arc<AtomicU64>,
    pub private_event_generation: Arc<AtomicU64>,
    pub private_reconciled_generation: Arc<AtomicU64>,
    private_overflow_generation: Option<u64>,
    private_event_expectations: Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    private_event_pending_since_ns: Option<u64>,
    private_last_frame_at_ns: Arc<AtomicU64>,
    pub market_definition: Arc<LatestSlot<MarketDefinition>>,
    pub market_definition_version: u64,
    pub contract_generation: u64,
    pub requested_enabled: bool,
    pub rollover_pending_enable: bool,
    selected_close_boundary_active: bool,
    /// True only when an operator Off/shutdown explicitly requested owned
    /// cleanup. A machinery fault is not market evidence and must not silently
    /// turn into periodic liquidation for the selected structural controllers.
    selected_off_cleanup_requested: bool,
    pub last_off_cleanup_ns: u64,
    pub source_stop: Arc<AtomicBool>,
    read_only: bool,
    writer_lease_path: PathBuf,
    log_tx: Option<SyncSender<String>>,
}

impl Session {
    pub fn bootstrap(profile_path: &Path) -> Result<Self, SessionError> {
        Self::bootstrap_with_mode(profile_path, false, false)
    }

    pub fn bootstrap_read_only(profile_path: &Path) -> Result<Self, SessionError> {
        Self::bootstrap_with_mode(profile_path, true, false)
    }

    pub fn bootstrap_simulation(profile_path: &Path) -> Result<Self, SessionError> {
        Self::bootstrap_with_mode(profile_path, false, true)
    }

    fn bootstrap_with_mode(
        profile_path: &Path,
        read_only: bool,
        fake: bool,
    ) -> Result<Self, SessionError> {
        let mut profile = BotProfile::load(profile_path)?;
        let selected_leg_profile =
            is_selected_leg_profile(&profile.stable_id, &profile.strategy_id);
        btc_source_mesh::set_diagnostics_allowed(!selected_leg_profile);
        if fake {
            let simulation_nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos());
            profile.bot_root = std::env::temp_dir().join(format!(
                "suite-simulation-{}-{}-{simulation_nonce}",
                profile.stable_id,
                std::process::id()
            ));
        }
        let (log_tx, log_error) = if selected_leg_profile {
            (None, None)
        } else {
            match start_log_writer(&profile) {
                Ok(sender) => (Some(sender), None),
                Err(error) => (None, Some(error)),
            }
        };
        let allocation = load_allocation_settings(&profile)?;
        let preferred_funds = allocation.fixed_amount;
        let now_ns = monotonic_ns();
        let mut market = CausalMarketState::empty(profile.asset, now_ns);
        market.wall_time_ms = lifecycle_clock_ms();
        let credential_config = CredentialConfig::for_profile_dir(profile.credential_dir.clone())
            .with_environment_overrides();
        let credentials = if fake {
            None
        } else {
            CredentialMaterial::load(&credential_config).ok()
        };
        let credentials_ready = credentials.is_some();
        let endpoints = EnvironmentEndpoints::for_environment(profile.environment)
            .map_err(|error| SessionError::Transport(error.to_string()))?;
        let rest = KalshiRestClient::new(endpoints, credentials)
            .map_err(|error| SessionError::Transport(error.to_string()))?;
        let gateway = if read_only {
            RestGateway::read_only(rest)
        } else {
            RestGateway::new(rest, fake)
        };
        let mechanism =
            strategies::mechanism_descriptor(&profile.strategy_id).ok_or_else(|| {
                SessionError::Runtime(format!(
                    "strategy has no Rust-owned mechanism descriptor: {}",
                    profile.strategy_id
                ))
            })?;
        if selected_leg_profile && !profile.strategy_params.is_empty() {
            return Err(SessionError::Runtime(
                "selected executable-leg profiles do not accept forecast or margin strategy parameters"
                    .to_owned(),
            ));
        }
        let mut production = ProductionDesktopRuntime::new(
            &profile.strategy_id,
            profile.stable_id.clone(),
            if selected_leg_profile {
                1
            } else {
                profile.horizons.stale_decision_ms
            },
            if selected_leg_profile {
                0.0
            } else {
                profile
                    .strategy_params
                    .get("economic_margin_per_contract")
                    .copied()
                    .unwrap_or(0.0)
            },
        )
        .map_err(|error| SessionError::Runtime(error.to_string()))?;
        production.set_selected_source_freshness(
            profile.freshness.market_ms,
            profile.freshness.spot_ms,
            profile.freshness.reference_ms,
        );
        if production.engine_id() != mechanism.strategy_id {
            return Err(SessionError::Runtime(format!(
                "production engine {} disagrees with mechanism {}",
                production.engine_id(),
                mechanism.strategy_id
            )));
        }
        if production.asset() != profile.asset {
            return Err(SessionError::Runtime(format!(
                "production engine {} is bound to {} but profile {} declares {}",
                production.engine_id(),
                production.asset().display(),
                profile.stable_id,
                profile.asset.display()
            )));
        }
        let mut ui = UiSnapshot {
            profile_id: profile.stable_id.clone(),
            strategy_id: mechanism.strategy_id.to_owned(),
            mechanism_name: mechanism.name.to_owned(),
            mechanism_form: mechanism.form.to_owned(),
            mechanism_description: mechanism.description.to_owned(),
            display_name: profile.display_name.clone(),
            asset: profile.asset,
            preferred_funds,
            preferred_percent: allocation.percent,
            allocation_mode: allocation.mode,
            quantity_rounding: allocation.rounding,
            environment: if fake {
                "simulation"
            } else {
                match profile.environment {
                    Environment::Production => "production",
                    Environment::Demo => "demo",
                }
            }
            .to_owned(),
            ..UiSnapshot::default()
        };
        let mut events = VecDeque::with_capacity(if selected_leg_profile { 0 } else { 200 });
        if let Some(error) = log_error {
            events.push_back(format!("operational log unavailable: {error}"));
        }
        if !selected_leg_profile {
            events.push_back(format!(
                "production {:?} engine and canonical data plane bound",
                production.engine()
            ));
            events.push_back(if credentials_ready {
                "credential files found; trading starts Off".to_owned()
            } else {
                "authenticated credential files unavailable; On disabled".to_owned()
            });
        }
        let mut owner = ExecutionOwner::new(
            profile.stable_id.clone(),
            profile.series_ticker.clone(),
            gateway,
        );
        owner.set_selected_profile(selected_leg_profile);
        owner.set_persistence_writes_enabled(!read_only);
        owner.quantity_rounding = allocation.rounding;
        let ownership_path = profile.bot_root.join("runtime/ownership.json");
        owner
            .set_ownership_path(ownership_path)
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        if credentials_ready
            && let Some(recovery_ticker) = owner.recovery_market_ticker().map(str::to_owned)
        {
            match owner
                .gateway
                .confirmed_terminal_recovery(&profile.stable_id, &recovery_ticker)
            {
                Ok(Some(view)) => {
                    owner
                        .reconcile_terminal_recovery(
                            &recovery_ticker,
                            view,
                            !read_only && !selected_leg_profile,
                        )
                        .map_err(|error| SessionError::Runtime(error.to_string()))?;
                    if !selected_leg_profile {
                        events.push_back(format!(
                            "reconciled finalized predecessor {recovery_ticker} to zero mutable exposure{}",
                            if read_only { " in memory" } else { " and retired its durable ambiguity" }
                        ));
                    }
                }
                Ok(None) if !selected_leg_profile => events.push_back(format!(
                    "durable recovery market {recovery_ticker} is not terminal and clean"
                )),
                Err(error) if !selected_leg_profile => events.push_back(format!(
                    "durable recovery market {recovery_ticker} could not be verified: {error}"
                )),
                Ok(None) | Err(_) => {}
            }
        }
        let writer_lease_path = session_writer_lease_path(&profile.bot_root, fake);
        let (source_ready, private_reconciled, initial_definition) = initialize_read_path(
            &profile,
            &mut market,
            &mut owner,
            credentials_ready,
            fake,
            &mut events,
        );
        owner.gateway.set_market_close_time(
            initial_definition
                .as_ref()
                .map(|definition| definition.close_time_ms),
        );
        if (credentials_ready || fake) && !read_only {
            let startup_result = if selected_leg_profile {
                owner.stabilize_restart_preserving_position(&writer_lease_path)
            } else {
                owner.cleanup(&writer_lease_path)
            };
            match startup_result {
                Ok(cleanup_events) => {
                    if let Some(detail) = cleanup_events.iter().find_map(|event| match event {
                        OwnerEvent::Fault(detail) => Some(detail.clone()),
                        _ => None,
                    }) {
                        owner.state.enabled = false;
                        owner.state.runtime = bot_domain::RuntimeState::Faulted;
                        "Faulted".clone_into(&mut ui.runtime);
                        ui.fault = Some(format!("{EXECUTION_OWNER_FAULT_PREFIX}{detail}"));
                    }
                    if !selected_leg_profile {
                        events.extend(cleanup_events.into_iter().map(|event| format!("{event:?}")));
                    }
                    if !selected_leg_profile && !owner.state.position.is_flat() {
                        events.push_back(
                            "selected-three restart preserved authoritative ownership for structural reevaluation; startup did not manufacture a sell"
                                .to_owned(),
                        );
                    }
                }
                Err(_error) if selected_leg_profile => {
                    owner.state.enabled = false;
                    owner.state.runtime = if owner.state.position.is_flat() {
                        bot_domain::RuntimeState::ReadyOff
                    } else {
                        bot_domain::RuntimeState::StoppedWithPosition
                    };
                    ui.runtime = if owner.state.position.is_flat() {
                        "ReadyOff".to_owned()
                    } else {
                        "StoppedWithPosition".to_owned()
                    };
                    ui.fault = None;
                }
                Err(error) => {
                    owner.state.enabled = false;
                    owner.state.runtime = bot_domain::RuntimeState::Faulted;
                    events.push_back(format!("startup residual cleanup failed: {error}"));
                    "Faulted".clone_into(&mut ui.runtime);
                    ui.fault = Some(format!("startup residual cleanup failed: {error}"));
                }
            }
        }
        let source_supervisor = Arc::new(Mutex::new(SourceSupervisor::with_private_capacity(256)));
        if let Ok(mut supervisor) = source_supervisor.lock() {
            for snapshot in market.sources.values().cloned() {
                supervisor.publish(snapshot);
            }
        }
        if !credentials_ready && !fake {
            ui.runtime.clone_from(&"Faulted".to_owned());
            ui.fault = Some("authenticated production credential files are unavailable".to_owned());
            owner.state.runtime = bot_domain::RuntimeState::Faulted;
        }
        ui.mandatory_public_data_ready = source_ready;
        ui.source_ready = source_ready;
        let private_stream_ready = fake;
        ui.private_stream_ready = private_stream_ready;
        if source_ready
            && (credentials_ready || fake)
            && ui.fault.is_none()
            && owner.state.runtime == bot_domain::RuntimeState::Booting
        {
            owner.state.runtime = if private_stream_ready && private_reconciled {
                bot_domain::RuntimeState::ReadyOff
            } else {
                bot_domain::RuntimeState::Connecting
            };
        }
        let effective_allocation = allocation.effective_allocation(owner.available_balance);
        ui.effective_allocation = effective_allocation;
        let decision = bot_domain::TargetDecision::flat(
            market.version,
            effective_allocation,
            "waiting for first causal evaluation",
        );
        market.account.available_balance = owner.available_balance;
        market.account.portfolio_value = owner.gateway.portfolio_value;
        let account_view = Arc::new(LatestSlot::default());
        account_view.publish(ObservedExchangeView {
            exchange: ExchangeView {
                yes_position: owner.state.position.yes,
                no_position: owner.state.position.no,
                owned_orders: owner.state.owned_orders.clone(),
                unowned_position_conflict: owner.state.unowned_position_conflict,
                available_balance: Some(owner.available_balance),
                resolved_client_order_ids: Vec::new(),
                open_orders_complete: true,
                last_fill: owner.state.last_fill.clone(),
            },
            owned_fill_basis: None,
            portfolio_value: owner.gateway.portfolio_value,
            account_position: ExchangePosition {
                market_ticker: owner.ticker.clone(),
                yes: owner.state.position.yes,
                no: owner.state.position.no,
            },
            observed_event_ids: BTreeSet::new(),
            requested_generation: 0,
        });
        let market_definition = Arc::new(LatestSlot::default());
        if let Some(definition) = initial_definition {
            market_definition.publish(definition);
        }
        let market_definition_version = market_definition.version();
        let private_connection = Arc::new(AtomicBool::new(private_stream_ready));
        let private_failure = Arc::new(LatestSlot::default());
        let private_reconcile_ok = Arc::new(AtomicBool::new(fake || private_reconciled));
        let private_reconciled_at_ns = Arc::new(AtomicU64::new(if fake || private_reconciled {
            now_ns
        } else {
            0
        }));
        let private_event_generation = Arc::new(AtomicU64::new(0));
        let private_reconciled_generation = Arc::new(AtomicU64::new(0));
        let private_event_expectations = Arc::new(Mutex::new(VecDeque::with_capacity(256)));
        let private_last_frame_at_ns = Arc::new(AtomicU64::new(if fake { now_ns } else { 0 }));
        if selected_leg_profile {
            events.clear();
        }
        Ok(Self {
            profile,
            allocation,
            market,
            owner,
            production,
            ui,
            events,
            credentials_ready: credentials_ready || fake,
            private_stream_ready,
            last_public_refresh_ns: now_ns,
            decision,
            decision_at_ns: now_ns,
            decision_sequence: 0,
            last_evaluated_state_version: 0,
            evaluation_latencies_us: VecDeque::with_capacity(128),
            source_admission_latencies_us: VecDeque::with_capacity(128),
            source_admission_max_us: 0,
            ordered_state_update_latencies_us: VecDeque::with_capacity(128),
            ordered_state_update_max_us: 0,
            poll_path_latencies_us: VecDeque::with_capacity(128),
            poll_path_max_us: 0,
            owner_apply_latencies_us: VecDeque::with_capacity(128),
            owner_apply_max_us: 0,
            selected_owner_commands: VecDeque::with_capacity(MAX_SELECTED_OWNER_COMMANDS),
            selected_rate_limited_retry: None,
            selected_owner_queue_latencies_us: VecDeque::with_capacity(128),
            selected_owner_queue_peak: 0,
            private_reconciliation_latencies_us: VecDeque::with_capacity(128),
            private_reconciliation_max_us: 0,
            private_event_admission_latencies_us: VecDeque::with_capacity(128),
            private_event_admission_max_us: 0,
            ordered_public_events_admitted: 0,
            ordered_public_queue_peak: 0,
            source_supervisor,
            ordered_public_events: Vec::with_capacity(MAX_ORDERED_EVENTS_PER_PROFILE),
            ordered_public_failed: false,
            selected_ordered_recovery_pending: false,
            account_view,
            account_view_version: 1,
            private_refresh_signal: Arc::new(AtomicBool::new(true)),
            private_connection,
            private_failure,
            private_failure_version: 0,
            private_reconcile_ok,
            private_reconciled_at_ns,
            private_event_generation,
            private_reconciled_generation,
            private_overflow_generation: None,
            private_event_expectations,
            private_event_pending_since_ns: None,
            private_last_frame_at_ns,
            market_definition,
            market_definition_version,
            contract_generation: 1,
            requested_enabled: false,
            rollover_pending_enable: false,
            selected_close_boundary_active: false,
            selected_off_cleanup_requested: false,
            last_off_cleanup_ns: now_ns,
            source_stop: Arc::new(AtomicBool::new(false)),
            read_only,
            writer_lease_path,
            log_tx,
        })
    }

    #[must_use]
    pub fn snapshot(&self) -> UiSnapshot {
        projection::snapshot(self)
    }

    #[must_use]
    pub(crate) fn ui_material_key(&self) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.contract_generation.hash(&mut hasher);
        self.requested_enabled.hash(&mut hasher);
        (self.owner.state.runtime as u8).hash(&mut hasher);
        self.owner.state.enabled.hash(&mut hasher);
        self.owner.state.position.yes.raw().hash(&mut hasher);
        self.owner.state.position.no.raw().hash(&mut hasher);
        (self.owner.state.ambiguity as u8).hash(&mut hasher);
        self.owner.state.unowned_position_conflict.hash(&mut hasher);
        self.private_stream_ready.hash(&mut hasher);
        self.ui.source_ready.hash(&mut hasher);
        self.decision.version.hash(&mut hasher);
        self.market.active_ticker.hash(&mut hasher);
        self.ui.fault.hash(&mut hasher);
        self.owner.state.continuity_degraded.hash(&mut hasher);
        self.owner.state.continuity_detail.hash(&mut hasher);
        if let Some(lifecycle) = &self.owner.state.owned_lifecycle {
            lifecycle.candidate_id.hash(&mut hasher);
            lifecycle.quantity.raw().hash(&mut hasher);
            lifecycle.private_revision.hash(&mut hasher);
        }
        for order in &self.owner.state.owned_orders {
            order.client_order_id.hash(&mut hasher);
            order.remaining_quantity.raw().hash(&mut hasher);
            order.filled_quantity.raw().hash(&mut hasher);
        }
        hasher.finish()
    }

    #[must_use]
    pub(crate) const fn exchange_mutations_allowed(&self) -> bool {
        !self.read_only
    }

    #[must_use]
    pub(crate) fn is_selected_profile(&self) -> bool {
        is_selected_leg_profile(&self.profile.stable_id, &self.profile.strategy_id)
    }

    fn apply_private_overflow_latch(&mut self) {
        let selected_leg_controller = self.production.uses_selected_leg_controller();
        let overflow_generation = self.private_event_generation.load(Ordering::Acquire);
        self.private_overflow_generation = Some(
            self.private_overflow_generation
                .map_or(overflow_generation, |current| {
                    current.max(overflow_generation)
                }),
        );
        self.private_stream_ready = false;
        if !selected_leg_controller {
            self.owner.state.enabled = false;
            self.requested_enabled = false;
            self.rollover_pending_enable = false;
            self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
        }
        self.private_reconcile_ok.store(false, Ordering::Release);
        self.private_reconciled_at_ns.store(0, Ordering::Release);
        self.private_refresh_signal.store(true, Ordering::Release);
        self.private_event_pending_since_ns
            .get_or_insert_with(monotonic_ns);
        self.ui.fault = Some(PRIVATE_EVENT_QUEUE_OVERFLOW.to_owned());
        record_unselected!(
            self,
            [if selected_leg_controller {
                "private account event queue overflowed; selected-three mutations are paused, ownership and the requested On state are preserved, and a fresh complete REST view is required"
                .to_owned()
            } else {
                "private account event queue overflowed; trading is Off, ownership is preserved, and cleanup is deferred until a fresh complete REST view"
                .to_owned()
            }]
        );
    }

    fn latch_pending_private_overflow(&mut self) -> bool {
        let overflowed = self
            .source_supervisor
            .lock()
            .is_ok_and(|mut supervisor| supervisor.take_private_overflow());
        if overflowed {
            self.apply_private_overflow_latch();
        }
        overflowed
    }

    fn latch_ordered_public_fault(&mut self, detail: String) {
        self.ordered_public_failed = true;
        if self.production.uses_selected_leg_controller() {
            self.ui.mandatory_public_data_ready = false;
            self.ui.source_ready = false;
            self.ui.fault = Some(detail.clone());
            record_unselected!(self, [detail]);
            return;
        }
        self.owner.state.enabled = false;
        self.requested_enabled = false;
        self.rollover_pending_enable = false;
        self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
        self.ui.mandatory_public_data_ready = false;
        self.ui.source_ready = false;
        self.ui.fault = Some(detail.clone());
        record_unselected!(self, [detail]);
    }

    fn apply_ordered_public_overflow_latch(&mut self) {
        if self.production.uses_selected_leg_controller() {
            self.ordered_public_failed = true;
            self.selected_ordered_recovery_pending = true;
            self.ui.mandatory_public_data_ready = false;
            self.ui.source_ready = false;
            self.ui.fault = Some(ORDERED_PUBLIC_EVENT_QUEUE_OVERFLOW.to_owned());
            record_unselected!(self, [
                "ordered public event queue overflowed; selected-three mutation evaluation is paused until the incomplete span is discarded and current exact snapshots establish a fresh causal baseline"
                    .to_owned(),
            ]);
        } else {
            self.latch_ordered_public_fault(ORDERED_PUBLIC_EVENT_QUEUE_OVERFLOW.to_owned());
        }
    }

    fn latch_pending_ordered_public_overflow(&mut self) -> bool {
        let overflowed = self
            .source_supervisor
            .lock()
            .is_ok_and(|mut supervisor| supervisor.take_ordered_public_overflow());
        if overflowed {
            self.apply_ordered_public_overflow_latch();
        }
        overflowed
    }

    pub fn set_enabled(&mut self, enabled: bool) -> Result<(), SessionError> {
        self.latch_pending_private_overflow();
        self.latch_pending_ordered_public_overflow();
        if enabled && self.ordered_public_failed {
            return Err(SessionError::Runtime(
                ORDERED_PUBLIC_EVENT_QUEUE_OVERFLOW.to_owned(),
            ));
        }
        if self.read_only {
            self.requested_enabled = false;
            self.rollover_pending_enable = false;
            self.owner.state.enabled = false;
            self.ui = self.snapshot();
            return if enabled {
                Err(SessionError::Runtime(
                    "read-only session structurally denies On".to_owned(),
                ))
            } else {
                record_unselected!(
                    self,
                    ["read-only Off retained without exchange cleanup mutation".to_owned()],
                );
                Ok(())
            };
        }
        let now_ns = monotonic_ns();
        let public_ready = usable_market_strike(&self.market)
            && mandatory_public_sources_ready(&self.market, &self.profile, now_ns)
            && self.production.required_ready();
        let private_ready = self.private_connection.load(Ordering::Acquire)
            && self.private_overflow_generation.is_none()
            && now_ns.saturating_sub(self.private_last_frame_at_ns.load(Ordering::Acquire))
                <= private_frame_max_age_ms(self.profile.freshness.private_ms)
                    .saturating_mul(1_000_000)
            && private_reconciliation_is_ready(
                self.private_reconcile_ok.load(Ordering::Acquire),
                now_ns,
                self.private_reconciled_at_ns.load(Ordering::Acquire),
                self.profile.freshness.private_ms,
                self.private_event_generation.load(Ordering::Acquire),
                self.private_reconciled_generation.load(Ordering::Acquire),
            );
        if !enabled && self.private_overflow_generation.is_some() {
            self.selected_off_cleanup_requested = self.production.uses_selected_leg_controller();
            self.requested_enabled = false;
            self.rollover_pending_enable = false;
            self.owner.state.enabled = false;
            self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
            record_unselected!(self, [
                "Off retained while private overflow awaits authoritative reconciliation; owned state was not mutated"
                    .to_owned(),
            ]);
            self.ui = self.snapshot();
            return Ok(());
        }
        let selected_leg_controller = self.production.uses_selected_leg_controller();
        if enabled
            && (!self.credentials_ready
                || !public_ready
                || !private_ready
                || self.market.active_ticker.is_none()
                || !usable_market_strike(&self.market)
                || self.ui.fault.is_some()
                || (!selected_leg_controller
                    && (self.market.account.unowned_position_conflict
                        || self.owner.state.unowned_position_conflict
                        || self.owner.state.ambiguity != bot_domain::Ambiguity::None)))
        {
            return Err(SessionError::Runtime(
                "live market, public sources, and private reconciliation are not ready".to_owned(),
            ));
        }
        if enabled && selected_leg_controller {
            let stabilization_events = self
                .owner
                .stabilize_restart_preserving_position(&self.writer_lease_path)
                .map_err(|error| {
                    SessionError::Runtime(format!(
                        "selected-three pre-enable order stabilization failed: {error}"
                    ))
                })?;
            let owner_fault = self.record_owner_events(stabilization_events);
            let open_order_remains = !self
                .owner
                .state
                .pending_cancel_exchange_order_ids
                .is_empty()
                || self
                    .owner
                    .state
                    .owned_orders
                    .iter()
                    .any(|order| !order.remaining_quantity.is_zero());
            if let Some(detail) = owner_fault {
                self.ui = self.snapshot();
                return Err(SessionError::Runtime(format!(
                    "selected-three pre-enable order stabilization faulted: {detail}"
                )));
            }
            if open_order_remains
                || self.owner.state.ambiguity != bot_domain::Ambiguity::None
                || self.owner.state.unowned_position_conflict
            {
                self.ui = self.snapshot();
                return Err(SessionError::Runtime(
                    "selected-three On denied until every recovered owned order is authoritatively absent"
                        .to_owned(),
                ));
            }
        }
        if !enabled && selected_leg_controller {
            self.selected_off_cleanup_requested = true;
        }
        let events = match self.owner.set_enabled(enabled, &self.writer_lease_path) {
            Ok(events) => events,
            Err(error) => {
                let detail = format!("set-enabled transition failed: {error}");
                self.latch_execution_owner_fault(detail.clone());
                self.ui = self.snapshot();
                return Err(SessionError::Runtime(detail));
            }
        };
        let enable_denied = enabled && !self.owner.state.enabled;
        let denial = enable_denied.then(|| {
            events
                .iter()
                .map(|event| format!("{event:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        });
        let owner_fault = self.record_owner_events(events);
        self.requested_enabled = self.owner.state.enabled;
        if enabled && self.owner.state.enabled {
            self.selected_off_cleanup_requested = false;
        }
        self.ui = self.snapshot();
        if let Some(detail) = owner_fault {
            return Err(SessionError::Runtime(format!(
                "execution owner rejected the transition: {detail}"
            )));
        }
        if let Some(detail) = denial {
            return Err(SessionError::Runtime(format!(
                "On was denied by the execution owner: {detail}"
            )));
        }
        Ok(())
    }
    pub fn set_allocation(
        &mut self,
        mode: AllocationMode,
        value: &str,
        rounding: QuantityRounding,
    ) -> Result<(), SessionError> {
        match mode {
            AllocationMode::Fixed => {
                let funds = MoneyMicros::from_decimal(value)?;
                if funds.raw() <= 0 {
                    return Err(SessionError::Runtime(
                        "fixed allocation must be positive".to_owned(),
                    ));
                }
                self.allocation.fixed_amount = funds;
            }
            AllocationMode::Percent => {
                let percent = PercentMicros::from_decimal(value)?;
                if percent.raw() <= 0 || percent.raw() > 100_000_000 {
                    return Err(SessionError::Runtime(
                        "percentage allocation must be above 0 and at most 100".to_owned(),
                    ));
                }
                self.allocation.percent = percent;
            }
        }
        self.allocation.mode = mode;
        self.allocation.rounding = rounding;
        persist_allocation_settings(&self.profile, self.allocation)?;
        self.owner.quantity_rounding = rounding;
        self.ui.allocation_mode = mode;
        self.ui.preferred_funds = self.allocation.fixed_amount;
        self.ui.preferred_percent = self.allocation.percent;
        self.ui.quantity_rounding = rounding;
        self.ui.effective_allocation = self
            .allocation
            .effective_allocation(self.owner.available_balance);
        record_unselected!(
            self,
            [format!(
                "allocation set: mode={mode:?}, value={value}, rounding={rounding:?}, effective=${}",
                self.ui.effective_allocation
            )]
        );
        self.decision.requested_funds = self.ui.effective_allocation;
        Ok(())
    }

    pub fn set_preferred_funds(&mut self, value: &str) -> Result<(), SessionError> {
        self.set_allocation(AllocationMode::Fixed, value, self.allocation.rounding)
    }
    pub fn shutdown(&mut self) -> Result<(), SessionError> {
        self.latch_pending_private_overflow();
        if self.production.uses_selected_leg_controller() {
            self.selected_off_cleanup_requested = true;
        }
        self.requested_enabled = false;
        self.rollover_pending_enable = false;
        if self.read_only {
            self.owner.state.enabled = false;
            self.stop_source_tasks();
            record_unselected!(
                self,
                ["read-only shutdown completed without exchange mutation".to_owned()]
            );
            return Ok(());
        }
        // Enter the non-writing state before any fallible reconciliation. A
        // transport or persistence error during cleanup must never leave the
        // evaluator authorized to submit another decision.
        self.owner.state.enabled = false;
        if self.private_overflow_generation.is_some() {
            self.owner.state.runtime = bot_domain::RuntimeState::StoppedWithPosition;
            record_unselected!(self, [
                "shutdown is waiting for authoritative private-overflow reconciliation before owned cleanup"
                    .to_owned(),
            ]);
            return Err(SessionError::Runtime(
                "shutdown is incomplete; private account truth requires fresh authoritative reconciliation"
                    .to_owned(),
            ));
        }
        let events = match self.owner.cleanup(&self.writer_lease_path) {
            Ok(events) => events,
            Err(error) => {
                let detail = format!("shutdown cleanup failed: {error}");
                self.latch_execution_owner_fault(detail.clone());
                return Err(SessionError::Runtime(detail));
            }
        };
        if let Some(detail) = self.record_owner_events(events) {
            return Err(SessionError::Runtime(format!(
                "shutdown cleanup faulted: {detail}"
            )));
        }
        if self.is_clean_for_exit() {
            self.owner
                .finish_selected_shutdown(Duration::from_millis(250), &self.writer_lease_path);
            self.stop_source_tasks();
            record_unselected!(
                self,
                ["shutdown completed with confirmed owned zero".to_owned()]
            );
            Ok(())
        } else {
            self.owner.state.runtime = bot_domain::RuntimeState::StoppedWithPosition;
            record_unselected!(
                self,
                ["shutdown is waiting for owned orders/exposure to reconcile to zero".to_owned(),]
            );
            Err(SessionError::Runtime(
                "shutdown is incomplete; owned exposure or order state remains".to_owned(),
            ))
        }
    }

    #[must_use]
    pub fn is_clean_for_exit(&self) -> bool {
        !self.owner.state.enabled
            && self.owner.state.position.is_flat()
            && self
                .owner
                .state
                .owned_orders
                .iter()
                .all(|order| order.remaining_quantity.is_zero())
            && self.owner.state.ambiguity == bot_domain::Ambiguity::None
            && !self.owner.state.unowned_position_conflict
            && self.owner.state.owned_lifecycle.is_none()
    }
    pub fn now_ms() -> i64 {
        i64::try_from(monotonic_ns() / 1_000_000).unwrap_or(i64::MAX)
    }

    #[must_use]
    pub fn recommended_poll_interval(&self) -> Duration {
        if self.production.uses_selected_leg_controller() {
            Duration::from_millis(2)
        } else {
            Duration::from_millis(50)
        }
    }

    pub(crate) fn projected_wall_deadline_ms(&self, lifecycle_deadline_ms: i64) -> i64 {
        wall_clock_ms()
            .saturating_add(lifecycle_deadline_ms.saturating_sub(self.market.wall_time_ms))
    }

    #[must_use]
    pub fn evaluator_p99_us(&self) -> u64 {
        latency_p99_us(&self.evaluation_latencies_us)
    }

    #[must_use]
    pub fn source_admission_p99_us(&self) -> u64 {
        latency_p99_us(&self.source_admission_latencies_us)
    }

    #[must_use]
    pub const fn source_admission_max_us(&self) -> u64 {
        self.source_admission_max_us
    }

    #[must_use]
    pub fn ordered_state_update_p99_us(&self) -> u64 {
        latency_p99_us(&self.ordered_state_update_latencies_us)
    }

    #[must_use]
    pub fn poll_path_p99_us(&self) -> u64 {
        latency_p99_us(&self.poll_path_latencies_us)
    }

    #[must_use]
    pub const fn poll_path_max_us(&self) -> u64 {
        self.poll_path_max_us
    }

    #[must_use]
    pub fn owner_apply_p99_us(&self) -> u64 {
        latency_p99_us(&self.owner_apply_latencies_us)
    }

    #[must_use]
    pub fn selected_owner_queue_p99_us(&self) -> u64 {
        latency_p99_us(&self.selected_owner_queue_latencies_us)
    }

    #[must_use]
    pub const fn owner_apply_max_us(&self) -> u64 {
        self.owner_apply_max_us
    }

    #[must_use]
    pub fn private_reconciliation_p99_us(&self) -> u64 {
        latency_p99_us(&self.private_reconciliation_latencies_us)
    }

    #[must_use]
    pub fn private_event_admission_p99_us(&self) -> u64 {
        latency_p99_us(&self.private_event_admission_latencies_us)
    }

    #[must_use]
    pub fn selected_close_execution_budget_ms(&self) -> u64 {
        let private_us = self.private_reconciliation_p99_us().max(1_000);
        let private_event_us = self.private_event_admission_p99_us().max(1_000);
        // Before the first mutation, use a fraction of the already measured
        // four-request private reconciliation as the same-host/API transport
        // estimate. Once each mutation kind exists its own p99 takes over.
        // This is a cold-start estimate derived from live machinery, not a
        // fixed strategy or holding horizon.
        let mutation_fallback_us = if self.gateway_mutation_p99_us() == 0 {
            private_us.saturating_add(3).saturating_div(4).max(1_000)
        } else {
            self.gateway_mutation_p99_us()
        };
        let cancel_us = match self.gateway_cancel_p99_us() {
            0 => mutation_fallback_us,
            measured => measured,
        };
        let sell_us = match self.gateway_sell_p99_us() {
            0 => mutation_fallback_us,
            measured => measured,
        };
        let scheduling_us = self.selected_close_scheduling_p99_us();
        let measured_us = cancel_us
            .saturating_add(sell_us)
            .saturating_add(private_event_us)
            .saturating_add(private_us)
            .saturating_add(scheduling_us);
        let safety_us = measured_us.saturating_div(4).max(100_000);
        measured_us
            .saturating_add(safety_us)
            .saturating_add(999)
            .saturating_div(1_000)
    }

    #[must_use]
    pub fn selected_close_scheduling_p99_us(&self) -> u64 {
        let causal_local_us = self
            .source_admission_p99_us()
            .saturating_add(self.ordered_state_update_p99_us())
            .saturating_add(self.evaluator_p99_us())
            .saturating_add(self.selected_owner_queue_p99_us())
            .saturating_add(self.owner_apply_p99_us());
        self.poll_path_p99_us().max(causal_local_us).max(1_000)
    }

    #[must_use]
    pub fn gateway_mutation_p99_us(&self) -> u64 {
        self.owner.gateway.mutation_p99_us()
    }

    #[must_use]
    pub fn gateway_cancel_p99_us(&self) -> u64 {
        self.owner.gateway.cancel_p99_us()
    }

    #[must_use]
    pub fn gateway_sell_p99_us(&self) -> u64 {
        self.owner.gateway.sell_p99_us()
    }

    #[must_use]
    pub const fn gateway_mutation_max_us(&self) -> u64 {
        self.owner.gateway.mutation_max_us
    }

    #[must_use]
    pub const fn ordered_public_events_admitted(&self) -> u64 {
        self.ordered_public_events_admitted
    }

    #[must_use]
    pub const fn ordered_public_queue_peak(&self) -> u64 {
        self.ordered_public_queue_peak
    }

    fn record_source_admission_latency(&mut self, received_at_ns: u64, admitted_at_ns: u64) {
        let latency_us = admitted_at_ns.saturating_sub(received_at_ns) / 1_000;
        record_latency_sample(&mut self.source_admission_latencies_us, latency_us);
        self.source_admission_max_us = self.source_admission_max_us.max(latency_us);
    }

    fn record_poll_path_latency(&mut self, elapsed: Duration) {
        let latency_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        record_latency_sample(&mut self.poll_path_latencies_us, latency_us);
        self.poll_path_max_us = self.poll_path_max_us.max(latency_us);
    }

    fn record_owner_apply_latency(&mut self, elapsed: Duration) {
        let latency_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        record_latency_sample(&mut self.owner_apply_latencies_us, latency_us);
        self.owner_apply_max_us = self.owner_apply_max_us.max(latency_us);
    }

    fn record_private_reconciliation_latency(&mut self, started_at_ns: u64, completed_at_ns: u64) {
        let latency_us = completed_at_ns.saturating_sub(started_at_ns) / 1_000;
        record_latency_sample(&mut self.private_reconciliation_latencies_us, latency_us);
        self.private_reconciliation_max_us = self.private_reconciliation_max_us.max(latency_us);
    }

    fn latch_execution_owner_fault(&mut self, detail: String) {
        let message = if detail.starts_with(EXECUTION_OWNER_FAULT_PREFIX) {
            detail
        } else {
            format!("{EXECUTION_OWNER_FAULT_PREFIX}{detail}")
        };
        self.owner.state.enabled = false;
        self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
        self.requested_enabled = false;
        self.rollover_pending_enable = false;
        self.ui.fault = Some(message.clone());
        record_unselected!(self, [message]);
    }

    fn record_owner_events(&mut self, events: Vec<OwnerEvent>) -> Option<String> {
        let fault = events.iter().find_map(|event| match event {
            OwnerEvent::Fault(detail) => Some(detail.clone()),
            OwnerEvent::SubmissionRejected { action, code }
                if !self.production.uses_selected_leg_controller() =>
            {
                Some(format!("{action:?} submission rejected: {code}"))
            }
            _ => None,
        });
        if events.iter().any(|event| matches!(event, OwnerEvent::Flat)) && !self.owner.state.enabled
        {
            self.selected_off_cleanup_requested = false;
        }
        if !self.is_selected_profile() {
            record_unselected!(self, events.into_iter().map(|event| format!("{event:?}")));
        }
        if let Some(detail) = &fault {
            self.latch_execution_owner_fault(detail.clone());
        }
        fault
    }

    fn apply_owner_decision(&mut self, decision: &bot_domain::TargetDecision) -> Option<u64> {
        let owner_apply_started = Instant::now();
        let result = self.owner.apply_decision(decision, &self.writer_lease_path);
        self.record_owner_apply_latency(owner_apply_started.elapsed());
        match result {
            Ok(events) => {
                let retry_after_ms = events
                    .iter()
                    .filter_map(|event| match event {
                        OwnerEvent::RateLimited { retry_after_ms, .. } => Some(*retry_after_ms),
                        _ => None,
                    })
                    .max();
                self.record_owner_events(events);
                retry_after_ms
            }
            Err(error) => {
                self.latch_execution_owner_fault(error.to_string());
                None
            }
        }
    }

    fn apply_owner_decision_if_private_current(
        &mut self,
        decision: &bot_domain::TargetDecision,
    ) -> (bool, Option<u64>) {
        let private_event_generation = self.private_event_generation.load(Ordering::Acquire);
        let private_reconciled_generation =
            self.private_reconciled_generation.load(Ordering::Acquire);
        let private_current = self.private_stream_ready
            && private_reconciled_generation >= private_event_generation
            && self.private_overflow_generation.is_none();
        let reconciled_reduction_current = decision.is_owned_limit_exit()
            && private_reconciliation_is_ready(
                self.private_reconcile_ok.load(Ordering::Acquire),
                monotonic_ns(),
                self.private_reconciled_at_ns.load(Ordering::Acquire),
                self.profile.freshness.private_ms,
                private_event_generation,
                private_reconciled_generation,
            )
            && self.private_overflow_generation.is_none()
            && self.owner.state.ambiguity == bot_domain::Ambiguity::None
            && !self.owner.state.unowned_position_conflict;
        if self.read_only
            || !self.owner.state.enabled
            || (!private_current && !reconciled_reduction_current)
        {
            return (false, None);
        }
        let has_owned_residual = !self.owner.state.position.is_flat()
            || self.owner.state.owned_orders.iter().any(|order| {
                !order.remaining_quantity.is_zero() && order.action == bot_domain::OrderAction::Buy
            });
        if defer_private_warming_flat(
            decision.side,
            self.production.private_truth_only_warming(),
            has_owned_residual,
        ) || (decision.side == bot_domain::TargetSide::Flat
            && self.production.preserve_owned_on_flat()
            && has_owned_residual)
        {
            // An acknowledged order/fill event temporarily invalidates the
            // private canonical contract until its REST image lands. Applying
            // that single warming Flat would cancel the order that caused the
            // event and create a self-sustaining create/cancel loop. Preserve
            // the owned residual fail-closed; a public-truth loss, close
            // boundary, economic exit, or persistent private failure still
            // reaches the normal reduction path.
            return (false, None);
        }
        let retry_after_ms = self.apply_owner_decision(decision);
        (true, retry_after_ms)
    }

    fn enqueue_selected_owner_command(&mut self, command: SelectedOwnerCommand) {
        if self.selected_owner_commands.len() >= MAX_SELECTED_OWNER_COMMANDS {
            self.latch_execution_owner_fault(
                "selected-three owner command queue overflowed; mutation authority stopped"
                    .to_owned(),
            );
            return;
        }
        self.selected_owner_commands.push_back(command);
        self.selected_owner_queue_peak = self
            .selected_owner_queue_peak
            .max(u64::try_from(self.selected_owner_commands.len()).unwrap_or(u64::MAX));
    }

    fn drain_selected_owner_commands(&mut self) {
        while let Some(command) = self.selected_owner_commands.pop_front() {
            let queue_latency_us = monotonic_ns()
                .saturating_sub(command.enqueued_at_ns)
                .saturating_div(1_000);
            record_latency_sample(
                &mut self.selected_owner_queue_latencies_us,
                queue_latency_us,
            );

            // Re-read private generations after evaluation. A private fill or
            // position event can arrive between the causal cut and this serial
            // mutation boundary; stale private truth may never authorize a
            // new order or turn temporary reconciliation into a liquidation.
            let (owner_application_allowed, retry_after_ms) =
                self.apply_owner_decision_if_private_current(&command.decision);
            let owner_submission_observed = self.owner.state.owned_orders.iter().any(|order| {
                order.intent_version == command.decision.version
                    && match command.transition.action {
                        strategies::executable_leg::LegAction::Enter => {
                            order.action == bot_domain::OrderAction::Buy
                        }
                        strategies::executable_leg::LegAction::Exit => {
                            order.action == bot_domain::OrderAction::Sell
                        }
                        _ => false,
                    }
            });
            if selected_transition_requires_defer(
                &command.transition,
                owner_application_allowed,
                owner_submission_observed,
            ) {
                if command.transition.is_entry() {
                    self.production
                        .defer_unsubmitted_selected_leg_entry(&command.transition);
                } else if command.transition.is_exit() {
                    self.production
                        .defer_unsubmitted_selected_leg_exit(&command.transition);
                }
            }
            if owner_submission_observed {
                self.selected_rate_limited_retry = None;
            } else if let Some((delay, transition)) = selected_rate_limited_retry(
                &command.transition,
                owner_submission_observed,
                retry_after_ms,
            ) {
                // A venue/local throttle is execution mechanics, not a new
                // market signal. Release this exact transition only after the
                // measured backoff, then let the controller re-evaluate the
                // current ladder and causal evidence instead of replaying a
                // stale order price or waiting for an unrelated adverse tick.
                self.selected_rate_limited_retry = Some((Instant::now() + delay, transition));
            }
            if command
                .transition
                .causes
                .iter()
                .any(|cause| cause == "close:real_exchange_lifecycle_boundary")
                && command.decision.is_owned_limit_exit()
                && owner_application_allowed
                && !owner_submission_observed
            {
                // The one-shot boundary edge has not produced a sell. Re-arm
                // only that exchange-mechanics edge so the next poll can try
                // again; this is not a strategy timer or an ordinary exit
                // signal retry.
                self.selected_close_boundary_active = false;
            }
            self.decision = command.decision;
            self.decision_at_ns = command.decision_at_ns;
        }
    }

    pub fn poll(&mut self) {
        let mut private_overflowed = self.latch_pending_private_overflow();
        self.latch_pending_ordered_public_overflow();
        let mut now_ns = monotonic_ns();
        let minimum_poll_ns = if self.production.uses_selected_leg_controller() {
            1_000_000
        } else {
            50_000_000
        };
        if now_ns.saturating_sub(self.last_public_refresh_ns) < minimum_poll_ns {
            return;
        }
        let poll_path_started = Instant::now();
        self.last_public_refresh_ns = now_ns;
        self.market.now_ns = now_ns;
        self.market.wall_time_ms = lifecycle_clock_ms();
        if self.owner.gateway.fake {
            self.private_connection.store(true, Ordering::Release);
            self.private_last_frame_at_ns
                .store(now_ns, Ordering::Release);
            self.private_reconcile_ok.store(true, Ordering::Release);
            self.private_reconciled_at_ns
                .store(now_ns, Ordering::Release);
            self.private_reconciled_generation.store(
                self.private_event_generation.load(Ordering::Acquire),
                Ordering::Release,
            );
            refresh_simulation_public_sources(&self.market, &self.source_supervisor, now_ns);
        }
        let mut private_event_messages = (!self.is_selected_profile()).then(Vec::new);
        self.ordered_public_events.clear();
        let source_supervisor = self.source_supervisor.clone();
        let (
            overflowed_after_drain,
            ordered_overflowed_after_drain,
            changed_latest,
            removed_latest,
            private_events,
        ) = if let Ok(mut supervisor) = source_supervisor.lock() {
            while let Some(event) = supervisor.pop_ordered_public() {
                self.ordered_public_events.push(event);
            }
            let changed_latest = supervisor.take_changed_latest();
            let mut private_events = Vec::new();
            while let Some(event) = supervisor.pop_private() {
                private_events.push(event);
            }
            (
                supervisor.take_private_overflow(),
                supervisor.take_ordered_public_overflow(),
                changed_latest,
                supervisor.take_removed_latest(),
                private_events,
            )
        } else {
            (false, false, BTreeMap::new(), BTreeSet::new(), Vec::new())
        };
        // Source tasks can publish after the initial poll timestamp but before
        // this drain acquires their queue lock. Advance the causal cut after
        // the handoff so those already-received events are admitted instead of
        // being misclassified as future data.
        now_ns = monotonic_ns();
        self.market.now_ns = now_ns;
        self.market.wall_time_ms = lifecycle_clock_ms();
        for source_id in removed_latest {
            self.market.sources.remove(&source_id);
            self.market.source_publication_ns.remove(&source_id);
        }
        for snapshot in changed_latest.into_values() {
            let status_only_projection =
                self.market
                    .sources
                    .get(&snapshot.source_id)
                    .is_some_and(|old| {
                        snapshot.status != old.status
                            && snapshot.family == old.family
                            && snapshot.source_time_ms == old.source_time_ms
                            && snapshot.received_at_ns == old.received_at_ns
                            && snapshot.version == old.version
                            && snapshot.value == old.value
                    });
            let is_new = self
                .market
                .sources
                .get(&snapshot.source_id)
                .is_none_or(|old| {
                    snapshot.version > old.version
                        || snapshot.received_at_ns > old.received_at_ns
                        || snapshot.status != old.status
                });
            if is_new {
                if !status_only_projection
                    && !self
                        .ordered_public_events
                        .iter()
                        .any(|event| event.source_id == snapshot.source_id)
                {
                    self.record_source_admission_latency(snapshot.received_at_ns, now_ns);
                }
                if let SourceValue::KalshiBook { book } = &snapshot.value {
                    for outcome in [bot_domain::Outcome::Yes, bot_domain::Outcome::No] {
                        if let Some(level) = book.best_wire_bid(outcome) {
                            self.owner.set_liquidation_price(outcome, level.price);
                        }
                    }
                }
                self.market.publish(snapshot);
            }
        }
        for event in private_events {
            let latency_us = now_ns.saturating_sub(event.received_at_ns) / 1_000;
            record_latency_sample(&mut self.private_event_admission_latencies_us, latency_us);
            self.private_event_admission_max_us =
                self.private_event_admission_max_us.max(latency_us);
            if let Some(messages) = &mut private_event_messages {
                messages.push(format!(
                    "private {} event received ({})",
                    event.kind, event.identity
                ));
            }
        }
        self.ordered_public_queue_peak = self
            .ordered_public_queue_peak
            .max(u64::try_from(self.ordered_public_events.len()).unwrap_or(u64::MAX));
        if overflowed_after_drain {
            self.apply_private_overflow_latch();
            private_overflowed = true;
        }
        if ordered_overflowed_after_drain {
            self.apply_ordered_public_overflow_latch();
        }
        if self.selected_ordered_recovery_pending {
            // `publish_ordered` updates each latest-value slot before reporting
            // overflow. The latest exact snapshots above are therefore valid
            // recovery baselines, while the queued span is incomplete and must
            // not be replayed into the controller.
            self.ordered_public_events.clear();
            self.production.recover_selected_ordered_gap(now_ns);
            self.selected_ordered_recovery_pending = false;
            self.ordered_public_failed = false;
            self.market.version = self.market.version.saturating_add(1);
            if self.ui.fault.as_deref() == Some(ORDERED_PUBLIC_EVENT_QUEUE_OVERFLOW) {
                self.ui.fault = None;
            }
            record_unselected!(self, [
                "selected-three ordered gap recovered to current exact snapshot baselines; entry evidence must begin strictly after the recovery cut"
                    .to_owned(),
            ]);
        }
        if let Some(messages) = private_event_messages {
            record_unselected!(self, messages);
        }
        let account_view_version = self.account_view.version();
        let mut fill_basis_error = None;
        if account_view_version > self.account_view_version {
            if let Some(mut observed) = self.account_view.read() {
                let requested_generation = observed.requested_generation;
                let private_revision = requested_generation.max(account_view_version);
                let mut owned_fill_basis = observed.owned_fill_basis.take();
                if let Some(basis) = &mut owned_fill_basis {
                    basis.private_revision = private_revision;
                }
                let overflow_view_qualified =
                    self.private_overflow_generation.is_some_and(|required| {
                        requested_generation >= required && observed.exchange.open_orders_complete
                    });
                self.account_view_version = account_view_version;
                if self.private_overflow_generation.is_some() && !overflow_view_qualified {
                    self.private_reconcile_ok.store(false, Ordering::Release);
                } else {
                    if self.owner.gateway.is_terminal_ticker(&self.owner.ticker)
                        && observed.exchange.owned_orders.is_empty()
                    {
                        settle_terminal_exchange_view(&mut observed.exchange);
                    }
                    if overflow_view_qualified {
                        self.owner
                            .sync_authoritative_exchange_view(observed.exchange);
                    } else {
                        self.owner.sync_exchange_view(observed.exchange);
                    }
                    if let Err(error) = self
                        .owner
                        .sync_authoritative_fill_basis(owned_fill_basis.as_ref(), private_revision)
                    {
                        fill_basis_error = Some(format!(
                            "authoritative private fill basis could not be persisted: {error}"
                        ));
                    }
                    self.market.account.portfolio_value = observed.portfolio_value;
                    self.market.version = self.market.version.saturating_add(1);
                }
                if overflow_view_qualified {
                    let reconciled_generation = self
                        .private_reconciled_generation
                        .load(Ordering::Acquire)
                        .max(requested_generation);
                    self.private_reconciled_generation
                        .store(reconciled_generation, Ordering::Release);
                    self.private_reconcile_ok.store(true, Ordering::Release);
                    self.private_reconciled_at_ns
                        .store(now_ns, Ordering::Release);
                    if let Ok(mut expectations) = self.private_event_expectations.lock() {
                        while expectations.front().is_some_and(|expectation| {
                            expectation.generation <= reconciled_generation
                        }) {
                            expectations.pop_front();
                        }
                    }
                    self.private_overflow_generation = None;
                    record_unselected!(
                        self,
                        [
                            if self.production.uses_selected_leg_controller()
                                && self.owner.state.enabled
                            {
                                "fresh complete REST account view reconciled private queue overflow; selected-three mutation authority may resume from authoritative ownership"
                            .to_owned()
                            } else {
                                "fresh complete REST account view reconciled private queue overflow; owned cleanup may resume while trading remains Off"
                            .to_owned()
                            }
                        ]
                    );
                }
                if self.private_overflow_generation.is_none() {
                    let private_snapshot = SourceSnapshot {
                        source_id: "kalshi-private-account".to_owned(),
                        asset: self.profile.asset,
                        family: bot_domain::SourceFamily::Kalshi,
                        source_time_ms: Some(wall_clock_ms()),
                        received_at_ns: now_ns,
                        version: self.account_view_version,
                        status: if self.private_connection.load(Ordering::Acquire) {
                            SourceStatus::Ready
                        } else {
                            SourceStatus::Degraded
                        },
                        value: SourceValue::Heartbeat,
                    };
                    self.market.publish(private_snapshot.clone());
                    publish_source(&self.source_supervisor, private_snapshot);
                }
            }
        }
        if let Some(error) = fill_basis_error {
            self.latch_execution_owner_fault(error);
        }
        let private_socket_ready = self.private_connection.load(Ordering::Acquire)
            && now_ns.saturating_sub(self.private_last_frame_at_ns.load(Ordering::Acquire))
                <= private_frame_max_age_ms(self.profile.freshness.private_ms)
                    .saturating_mul(1_000_000);
        if self.private_failure.version() > self.private_failure_version {
            self.private_failure_version = self.private_failure.version();
            if let Some(detail) = self.private_failure.read() {
                record_unselected!(self, [detail.clone()]);
                if !private_socket_ready {
                    self.ui.fault = Some(detail);
                }
            }
        }
        let private_event_generation = self.private_event_generation.load(Ordering::Acquire);
        let private_reconciled_generation =
            self.private_reconciled_generation.load(Ordering::Acquire);
        let private_event_pending = private_reconciled_generation < private_event_generation;
        if private_event_pending {
            self.private_event_pending_since_ns.get_or_insert(now_ns);
        } else if let Some(started_at_ns) = self.private_event_pending_since_ns.take() {
            self.record_private_reconciliation_latency(started_at_ns, now_ns);
        }
        let private_event_timed_out = self.private_event_pending_since_ns.is_some_and(|started| {
            now_ns.saturating_sub(started)
                > self.profile.freshness.private_ms.saturating_mul(1_000_000)
        });
        let private_reconciliation_ready = private_reconciliation_is_ready(
            self.private_reconcile_ok.load(Ordering::Acquire),
            now_ns,
            self.private_reconciled_at_ns.load(Ordering::Acquire),
            self.profile.freshness.private_ms,
            private_event_generation,
            private_reconciled_generation,
        );
        self.private_stream_ready = private_socket_ready
            && private_reconciliation_ready
            && self.private_overflow_generation.is_none();
        if self.owner.state.enabled && private_event_timed_out {
            let newly_timed_out =
                self.ui.fault.as_deref() != Some(PRIVATE_EVENT_RECONCILIATION_TIMED_OUT);
            self.ui.fault = Some(PRIVATE_EVENT_RECONCILIATION_TIMED_OUT.to_owned());
            if self.production.uses_selected_leg_controller() {
                if newly_timed_out {
                    record_unselected!(self, [
                        "private event was not reflected by REST before the freshness deadline; selected-three mutations are paused without converting the account-data failure into an owned sale"
                            .to_owned(),
                    ]);
                }
            } else {
                self.owner.state.enabled = false;
                self.requested_enabled = false;
                self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
                record_unselected!(self, [
                    "private event was not reflected by REST before the freshness deadline; trading is Off and cleanup is deferred until account state is trustworthy"
                        .to_owned(),
                ]);
            }
        }
        let private_source_faulted = self
            .market
            .sources
            .get("kalshi-private-account")
            .is_some_and(|source| source.status == SourceStatus::Faulted);
        if self.private_overflow_generation.is_some() {
            self.ui.fault = Some(PRIVATE_EVENT_QUEUE_OVERFLOW.to_owned());
        } else if self.private_stream_ready {
            let recovered_from_private_truth_fault =
                self.ui.fault.as_deref().is_some_and(|fault| {
                    fault == PRIVATE_EVENT_RECONCILIATION_TIMED_OUT
                        || fault == PRIVATE_EVENT_QUEUE_OVERFLOW
                });
            if self.ui.fault.as_deref().is_some_and(|fault| {
                fault == PRIVATE_STREAM_RECONNECTING
                    || fault == PRIVATE_RECONCILIATION_UNAVAILABLE
                    || fault == PRIVATE_EVENT_RECONCILING
                    || fault == PRIVATE_EVENT_RECONCILIATION_TIMED_OUT
                    || fault == PRIVATE_EVENT_QUEUE_OVERFLOW
            }) {
                self.ui.fault = None;
            }
            if recovered_from_private_truth_fault
                && !self.owner.state.enabled
                && self.owner.state.runtime == bot_domain::RuntimeState::Faulted
            {
                self.owner.state.runtime = bot_domain::RuntimeState::Connecting;
            }
        } else if private_event_pending && !private_event_timed_out {
            self.ui.fault = Some(PRIVATE_EVENT_RECONCILING.to_owned());
        } else if !private_reconciliation_ready && self.ui.fault.is_none() {
            self.ui.fault = Some(PRIVATE_RECONCILIATION_UNAVAILABLE.to_owned());
        } else if private_source_faulted && self.ui.fault.is_none() {
            self.ui.fault = Some(PRIVATE_STREAM_RECONNECTING.to_owned());
        }
        if !self.read_only
            && self.owner.state.enabled
            && !self.private_stream_ready
            && !private_event_pending
            && !private_overflowed
            && self.private_overflow_generation.is_none()
            // A private WebSocket outage is not evidence that an owned
            // binary-contract leg ended. The selected controller blocks
            // increases through `private_ready`, while a fresh complete REST
            // image can still authorize an exact owned reduction through
            // `private_reduction_ready`. Ambiguity/overflow/timeouts retain
            // their separate fail-closed paths above.
            && !self.production.uses_selected_leg_controller()
        {
            let clean_closed_contract_transition = self
                .market
                .close_time_ms
                .is_some_and(|close_time| close_time <= Session::now_ms())
                && self.owner.state.position.is_flat()
                && !self
                    .owner
                    .state
                    .owned_orders
                    .iter()
                    .any(|order| !order.remaining_quantity.is_zero())
                && self.owner.state.ambiguity == bot_domain::Ambiguity::None
                && !self.owner.state.unowned_position_conflict;
            self.owner.state.enabled = false;
            if clean_closed_contract_transition {
                self.rollover_pending_enable = self.requested_enabled;
                self.owner.state.runtime = bot_domain::RuntimeState::Connecting;
                record_unselected!(self, [
                    "private readiness changed at a clean closed-contract boundary; mutation authority is revoked while the requested On state waits for successor private truth"
                        .to_owned(),
                ]);
            } else {
                self.requested_enabled = false;
                self.owner.state.runtime = bot_domain::RuntimeState::Faulted;
                record_unselected!(
                    self,
                    [
                        "private readiness lost; trading stopped and owned cleanup requested"
                            .to_owned(),
                    ]
                );
                match self.owner.cleanup(&self.writer_lease_path) {
                    Ok(events) => {
                        self.record_owner_events(events);
                    }
                    Err(error) => {
                        self.latch_execution_owner_fault(format!(
                            "private readiness cleanup failed: {error}"
                        ));
                    }
                }
            }
        }
        let has_owned_residual = !self.owner.state.position.is_flat()
            || self
                .owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            || self.owner.state.ambiguity != bot_domain::Ambiguity::None
            || self.owner.state.unowned_position_conflict;
        if !self.read_only
            && !self.owner.state.enabled
            && has_owned_residual
            && (!self.production.uses_selected_leg_controller()
                || self.selected_off_cleanup_requested)
            && !private_event_pending
            && private_reconciliation_ready
            && self.private_overflow_generation.is_none()
            && now_ns.saturating_sub(self.last_off_cleanup_ns) >= 1_000_000_000
        {
            self.last_off_cleanup_ns = now_ns;
            match self.owner.cleanup(&self.writer_lease_path) {
                Ok(events) => {
                    self.record_owner_events(events);
                }
                Err(error) => {
                    self.latch_execution_owner_fault(format!(
                        "periodic Off cleanup failed: {error}"
                    ));
                }
            }
        }
        let ticker_before_rollover = self.market.active_ticker.clone();
        self.maybe_rollover(now_ns);
        if self.market.active_ticker != ticker_before_rollover {
            discard_unattributed_contract_local_events(&mut self.ordered_public_events);
        }
        self.market.account.yes_position = self.owner.state.position.yes;
        self.market.account.no_position = self.owner.state.position.no;
        self.market.account.available_balance = self.owner.available_balance;
        self.market.account.owned_orders = self.owner.state.owned_orders.clone();
        self.market
            .account
            .last_fill
            .clone_from(&self.owner.state.last_fill);
        self.market.account.reconciled_at_ns =
            self.private_reconciled_at_ns.load(Ordering::Acquire);
        self.market.account.unowned_position_conflict = self.owner.state.unowned_position_conflict;
        self.market
            .account
            .owned_lifecycle
            .clone_from(&self.owner.state.owned_lifecycle);
        let price_tick = self
            .owner
            .price_ranges
            .as_ref()
            .and_then(|ranges| ranges.0.iter().map(|range| range.tick).min())
            .unwrap_or_else(|| bot_domain::PriceMicros::from_raw(10_000));
        let mut ordered_public_fault = None;
        let mut ordered_public_changed = false;
        if !self.ordered_public_failed {
            for (index, source) in self.ordered_public_events.iter().enumerate() {
                let admission_ns = now_ns.saturating_add(u64::try_from(index).unwrap_or(u64::MAX));
                let state_update_started = Instant::now();
                let admission = self.production.admit_ordered_public(
                    &self.market,
                    source,
                    price_tick,
                    self.contract_generation,
                    admission_ns,
                );
                let state_update_us =
                    u64::try_from(state_update_started.elapsed().as_micros()).unwrap_or(u64::MAX);
                record_latency_sample(&mut self.ordered_state_update_latencies_us, state_update_us);
                self.ordered_state_update_max_us =
                    self.ordered_state_update_max_us.max(state_update_us);
                match admission {
                    Ok(true) => {
                        ordered_public_changed = true;
                        let latency_us = admission_ns.saturating_sub(source.received_at_ns) / 1_000;
                        record_latency_sample(&mut self.source_admission_latencies_us, latency_us);
                        self.source_admission_max_us = self.source_admission_max_us.max(latency_us);
                        self.ordered_public_events_admitted =
                            self.ordered_public_events_admitted.saturating_add(1);
                    }
                    Ok(false) => {
                        ordered_public_fault = Some(format!(
                            "{PRODUCTION_RUNTIME_FAULT_PREFIX}ordered source {} has no profile-owned ordered contract",
                            source.source_id
                        ));
                        break;
                    }
                    Err(error) => {
                        ordered_public_fault = Some(format!(
                            "{PRODUCTION_RUNTIME_FAULT_PREFIX}ordered event admission failed: {error}"
                        ));
                        break;
                    }
                }
            }
        }
        if let Some(detail) = ordered_public_fault {
            self.latch_ordered_public_fault(detail);
        }
        let close_execution_budget_ms = if self.production.uses_selected_leg_controller() {
            self.selected_close_execution_budget_ms()
        } else {
            self.profile.horizons.entry_stop_before_close_ms
        };
        let closing = self.market.close_time_ms.is_some_and(|close_time| {
            close_time.saturating_sub(Session::now_ms())
                <= i64::try_from(close_execution_budget_ms).unwrap_or(i64::MAX)
        });
        let close_boundary_requires_evaluation = close_boundary_requires_evaluation(
            closing,
            self.selected_close_boundary_active,
            self.production.uses_selected_leg_controller(),
            self.decision.side,
            has_owned_residual,
        );
        self.selected_close_boundary_active =
            closing && self.production.uses_selected_leg_controller();
        let selected_close_despite_ordered_fault = self.ordered_public_failed
            && closing
            && has_owned_residual
            && self.production.uses_selected_leg_controller();
        let selected_retry_due = self
            .selected_rate_limited_retry
            .as_ref()
            .is_some_and(|(not_before, _)| Instant::now() >= *not_before);
        if selected_retry_due && let Some((_, transition)) = self.selected_rate_limited_retry.take()
        {
            if transition.is_entry() {
                self.production
                    .defer_unsubmitted_selected_leg_entry(&transition);
            } else if transition.is_exit() {
                self.production
                    .defer_unsubmitted_selected_leg_exit(&transition);
            }
        }
        let inputs_changed = (!self.ordered_public_failed || selected_close_despite_ordered_fault)
            && (ordered_public_changed
                || self.market.version != self.last_evaluated_state_version
                || selected_retry_due)
            && self.production.evaluation_due(now_ns);
        let decision_stale = now_ns.saturating_sub(self.decision_at_ns)
            >= self
                .decision
                .stale_after_ms
                .max(1)
                .saturating_mul(1_000_000);
        let target_allocation = self
            .allocation
            .effective_allocation(self.owner.available_balance);
        self.ui.effective_allocation = target_allocation;
        let next_decision = if (!self.ordered_public_failed || selected_close_despite_ordered_fault)
            && (inputs_changed || close_boundary_requires_evaluation)
        {
            let evaluation_started = Instant::now();
            let result = self.production.evaluate(ProductionRuntimeInput {
                market: &self.market,
                target_allocation,
                available_balance: self.owner.available_balance,
                fees: self.owner.fees,
                maker_fees: self.owner.maker_fees,
                max_quantity: self.owner.max_quantity,
                price_tick,
                price_ranges: self.owner.price_ranges.as_ref(),
                contract_generation: self.contract_generation,
                private_ready: self.private_stream_ready
                    && !private_event_pending
                    && self.private_overflow_generation.is_none()
                    && self.owner.state.ambiguity == bot_domain::Ambiguity::None
                    && !self.owner.state.unowned_position_conflict,
                private_reduction_ready: private_reconciliation_ready
                    && !private_event_pending
                    && self.private_overflow_generation.is_none()
                    && self.owner.state.ambiguity == bot_domain::Ambiguity::None
                    && !self.owner.state.unowned_position_conflict,
                closing,
                quantity_rounding: self.allocation.rounding,
            });
            let decision = match result {
                Ok(decision) => {
                    if self
                        .ui
                        .fault
                        .as_deref()
                        .is_some_and(|fault| fault.starts_with(PRODUCTION_RUNTIME_FAULT_PREFIX))
                    {
                        self.ui.fault = None;
                    }
                    decision
                }
                Err(error) => {
                    let detail = format!("{PRODUCTION_RUNTIME_FAULT_PREFIX}{error}");
                    if self.ui.fault.as_deref() != Some(detail.as_str()) {
                        record_unselected!(self, [detail.clone()]);
                    }
                    self.ui.fault = Some(detail.clone());
                    self.production.preserve_owned_after_failed_evaluation(
                        !self.owner.state.position.is_flat(),
                    );
                    bot_domain::TargetDecision::flat(self.market.version, target_allocation, detail)
                }
            };
            let transition = self.production.take_last_leg_transition();
            let evaluation_us =
                u64::try_from(evaluation_started.elapsed().as_micros()).unwrap_or(u64::MAX);
            record_latency_sample(&mut self.evaluation_latencies_us, evaluation_us);
            self.last_evaluated_state_version = self.market.version;
            Some((decision, transition))
        } else if stale_entry_requires_cancel(
            decision_stale,
            self.decision.side,
            self.owner.state.position.is_flat(),
            self.production.uses_selected_leg_controller(),
        ) {
            Some((
                bot_domain::TargetDecision::flat(
                    self.market.version,
                    target_allocation,
                    "unfilled entry decision expired without a fresh causal input",
                ),
                None,
            ))
        } else {
            None
        };
        if let Some((mut decision, transition)) = next_decision {
            self.decision_sequence = self.decision_sequence.saturating_add(1);
            decision.version = self.decision_sequence;
            decision.requested_funds = target_allocation;
            if let Some(transition) = transition {
                self.enqueue_selected_owner_command(SelectedOwnerCommand {
                    enqueued_at_ns: monotonic_ns(),
                    decision_at_ns: now_ns,
                    transition,
                    decision,
                });
                self.drain_selected_owner_commands();
            } else {
                // Legacy engines retain the pre-existing direct serial-owner
                // path. The bounded structural-command path is deliberately
                // scoped to the selected three so their replacement cannot
                // silently alter another bot's controller or order behavior.
                let _ = self.apply_owner_decision_if_private_current(&decision);
                self.decision = decision;
                self.decision_at_ns = now_ns;
            }
        }
        self.ui.mandatory_public_data_ready = !self.ordered_public_failed
            && usable_market_strike(&self.market)
            && mandatory_public_sources_ready(&self.market, &self.profile, now_ns);
        self.ui.source_ready =
            self.ui.mandatory_public_data_ready && self.production.required_ready();
        self.ui.private_stream_ready = self.private_stream_ready;
        if !self.owner.state.enabled
            && matches!(
                self.owner.state.runtime,
                bot_domain::RuntimeState::Booting
                    | bot_domain::RuntimeState::Connecting
                    | bot_domain::RuntimeState::ReadyOff
            )
        {
            let has_current_owned_residual = !self.owner.state.position.is_flat()
                || self
                    .owner
                    .state
                    .owned_orders
                    .iter()
                    .any(|order| !order.remaining_quantity.is_zero())
                || self.owner.state.ambiguity != bot_domain::Ambiguity::None
                || self.owner.state.unowned_position_conflict;
            self.owner.state.runtime = if has_current_owned_residual {
                bot_domain::RuntimeState::StoppedWithPosition
            } else if self.ui.source_ready
                && self.credentials_ready
                && self.market.active_ticker.is_some()
                && self.private_stream_ready
                && self.ui.fault.is_none()
            {
                bot_domain::RuntimeState::ReadyOff
            } else {
                bot_domain::RuntimeState::Connecting
            };
        }
        self.maybe_restore_rollover_authority(now_ns);
        self.owner.refresh_continuity_status();
        self.record_poll_path_latency(poll_path_started.elapsed());
    }

    fn maybe_restore_rollover_authority(&mut self, now_ns: u64) {
        if !self.read_only
            && self.rollover_pending_enable
            && self.requested_enabled
            && self
                .market
                .close_time_ms
                .is_some_and(|close_time| close_time > Session::now_ms())
            && usable_market_strike(&self.market)
            && mandatory_public_sources_ready(&self.market, &self.profile, now_ns)
            && self.private_stream_ready
            && self.market.active_ticker.is_some()
            && self.ui.fault.is_none()
        {
            match self.owner.set_enabled(true, &self.writer_lease_path) {
                Ok(events) => {
                    let owner_fault = self.record_owner_events(events);
                    self.requested_enabled = self.owner.state.enabled;
                    self.rollover_pending_enable = false;
                    if owner_fault.is_none() && !self.owner.state.enabled {
                        record_unselected!(
                            self,
                            [
                                "successor On re-enable was denied by the execution owner"
                                    .to_owned()
                            ]
                        );
                    }
                }
                Err(error) => {
                    self.latch_execution_owner_fault(format!(
                        "successor On re-enable failed: {error}"
                    ));
                }
            }
        }
    }

    fn maybe_rollover(&mut self, now_ns: u64) {
        let definition_version = self.market_definition.version();
        if definition_version <= self.market_definition_version {
            return;
        }
        let Some(definition) = self.market_definition.read() else {
            self.market_definition_version = definition_version;
            return;
        };
        if self.market.active_ticker.as_deref() == Some(definition.ticker.as_str()) {
            if definition
                .strike
                .is_some_and(|strike| strike.is_finite() && strike > 0.0)
            {
                let quantity_step = bot_domain::QuantityCenticontracts::from_raw(
                    definition.fractional.quantity_step_raw.max(1),
                );
                let rules_changed = self.market.strike != definition.strike
                    || self.market.settlement_decimals != definition.settlement_decimals
                    || self.market.equality_resolves_yes != definition.equality_resolves_yes
                    || self.market.quantity_step != quantity_step
                    || self.market.fractional_trading_enabled != definition.fractional.enabled
                    || self.owner.price_ranges.as_ref() != Some(&definition.price_ranges);
                self.market.open_time_ms = Some(local_instant_ms(definition.open_time_ms));
                self.market.close_time_ms = Some(local_deadline_ms(definition.close_time_ms));
                self.owner
                    .gateway
                    .set_market_close_time(Some(definition.close_time_ms));
                if rules_changed {
                    self.market.strike = definition.strike;
                    self.market.settlement_decimals = definition.settlement_decimals;
                    self.market.equality_resolves_yes = definition.equality_resolves_yes;
                    self.market.quantity_step = quantity_step;
                    self.market.fractional_trading_enabled = definition.fractional.enabled;
                    self.owner.quantity_step = quantity_step;
                    self.owner.set_price_ranges(definition.price_ranges.clone());
                    self.market.version = self.market.version.saturating_add(1);
                    self.contract_generation = self.contract_generation.saturating_add(1);
                    record_unselected!(
                        self,
                        ["refreshed active market settlement rules".to_owned()]
                    );
                }
            }
            if let Some(fees) = definition.liquidity_fees
                && (fees.taker != self.owner.fees || fees.maker != self.owner.maker_fees)
            {
                self.owner.fees = fees.taker;
                self.owner.maker_fees = fees.maker;
                record_unselected!(
                    self,
                    ["updated exchange fee metadata for active event".to_owned()]
                );
            }
            self.market_definition_version = definition_version;
            return;
        }
        if self.private_overflow_generation.is_some() {
            self.ui.fault = Some(PRIVATE_EVENT_QUEUE_OVERFLOW.to_owned());
            return;
        }
        let current_closed = self
            .market
            .close_time_ms
            .is_none_or(|close_time| close_time <= Session::now_ms());
        if !current_closed || definition.open_time_ms > wall_clock_ms() {
            return;
        }
        if definition
            .strike
            .is_none_or(|strike| !strike.is_finite() || strike <= 0.0)
        {
            self.market_definition_version = definition_version;
            self.ui.source_ready = false;
            record_unselected!(
                self,
                [format!(
                    "successor market {} is open but its settlement strike is not yet usable",
                    definition.ticker
                )]
            );
            return;
        }
        if self.owner.state.enabled
            || !self.owner.state.position.is_flat()
            || self
                .owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            || self.owner.state.unowned_position_conflict
            || self.owner.state.ambiguity != bot_domain::Ambiguity::None
        {
            if self.read_only {
                let detail = "read-only successor observation blocked by residual account state";
                if self.ui.fault.as_deref() != Some(detail) {
                    record_unselected!(self, [detail.to_owned()]);
                }
                self.ui.fault = Some(detail.to_owned());
                return;
            }
            // Preserve the operator's requested state for a clean successor,
            // but revoke mutation authority before fallible cleanup starts.
            self.owner.state.enabled = false;
            match self.owner.cleanup(&self.writer_lease_path) {
                Ok(events) => {
                    if self.record_owner_events(events).is_some() {
                        return;
                    }
                }
                Err(error) => {
                    self.latch_execution_owner_fault(format!("rollover cleanup failed: {error}"));
                    return;
                }
            }
        }
        if !self.owner.state.position.is_flat()
            || self
                .owner
                .state
                .owned_orders
                .iter()
                .any(|order| !order.remaining_quantity.is_zero())
            || self.owner.state.unowned_position_conflict
            || self.owner.state.ambiguity != bot_domain::Ambiguity::None
        {
            self.ui.fault = Some("successor blocked by unresolved account state".to_owned());
            record_unselected!(
                self,
                ["successor rollover blocked by unresolved account state".to_owned()]
            );
            return;
        }
        let Some(fees) = definition.liquidity_fees else {
            self.market_definition_version = definition_version;
            self.ui.source_ready = false;
            self.ui.fault = Some("successor exact fee metadata is not prepared".to_owned());
            record_unselected!(
                self,
                ["successor exact fee metadata is not prepared".to_owned()]
            );
            return;
        };
        self.owner.fees = fees.taker;
        self.owner.maker_fees = fees.maker;
        self.owner.ticker.clone_from(&definition.ticker);
        self.owner.quantity_step = bot_domain::QuantityCenticontracts::from_raw(
            definition.fractional.quantity_step_raw.max(1),
        );
        self.market.quantity_step = self.owner.quantity_step;
        self.market.fractional_trading_enabled = definition.fractional.enabled;
        self.owner.set_price_ranges(definition.price_ranges.clone());
        self.market.active_ticker = Some(definition.ticker.clone());
        self.market.open_time_ms = Some(local_instant_ms(definition.open_time_ms));
        self.market.close_time_ms = Some(local_deadline_ms(definition.close_time_ms));
        self.owner
            .gateway
            .set_market_close_time(Some(definition.close_time_ms));
        self.market.strike = definition.strike;
        self.market.settlement_decimals = definition.settlement_decimals;
        self.market.equality_resolves_yes = definition.equality_resolves_yes;
        reset_market_interval_sources(&mut self.market, &self.source_supervisor);
        self.market.now_ns = now_ns;
        self.market.wall_time_ms = lifecycle_clock_ms();
        self.market.version = self.market.version.saturating_add(1);
        self.contract_generation = self.contract_generation.saturating_add(1);
        self.market_definition_version = definition_version;
        self.rollover_pending_enable = self.requested_enabled;
        record_unselected!(
            self,
            [format!("installed successor market {}", definition.ticker)]
        );
    }

    pub fn start_source_tasks(&self) {
        if self.owner.gateway.fake {
            return;
        }
        let stop = self.source_stop.clone();
        let sources = self.source_supervisor.clone();
        let asset = self.profile.asset;
        let client = self.owner.gateway.client.clone();
        spawn_market_discovery_task(
            client.clone(),
            self.profile.series_ticker.clone(),
            self.market_definition.clone(),
            self.source_stop.clone(),
        );
        spawn_public_source_tasks(asset, sources.clone(), stop.clone());
        if let (Some(inventory), Some(secret_root)) = (
            self.profile.source_inventory.as_deref(),
            self.profile.source_secret_dir.as_deref(),
        ) && btc_source_mesh::start(
            asset,
            inventory,
            secret_root,
            self.production.uses_selected_leg_controller(),
            sources.clone(),
            stop.clone(),
            client.clone(),
        )
        .is_err()
        {
            publish_source(
                &sources,
                SourceSnapshot {
                    source_id: btc_source_mesh::control_source_id(asset).to_owned(),
                    asset,
                    family: bot_domain::SourceFamily::Spot,
                    source_time_ms: None,
                    received_at_ns: monotonic_ns(),
                    version: 1,
                    status: SourceStatus::Faulted,
                    value: SourceValue::Heartbeat,
                },
            );
        }
        if self
            .profile
            .mandatory_sources
            .iter()
            .chain(&self.profile.optional_sources)
            .any(|source| source == "solana-mainnet-rpc")
        {
            spawn_solana_rpc_task(sources.clone(), stop.clone());
        }
        if self
            .profile
            .mandatory_sources
            .iter()
            .chain(&self.profile.optional_sources)
            .any(|source| source == "route-quotes")
        {
            spawn_solana_route_task(sources.clone(), stop.clone());
        }
        if self.credentials_ready {
            let initial_ticker = self.market.active_ticker.clone();
            let known_exchange_order_ids = self.owner.gateway.known_exchange_order_ids_handle();
            spawn_private_reconcile_task(
                client.clone(),
                self.profile.stable_id.clone(),
                initial_ticker.clone(),
                known_exchange_order_ids,
                self.market_definition.clone(),
                self.account_view.clone(),
                self.private_reconcile_ok.clone(),
                self.private_reconciled_at_ns.clone(),
                self.private_event_generation.clone(),
                self.private_reconciled_generation.clone(),
                self.private_event_expectations.clone(),
                self.private_refresh_signal.clone(),
                self.source_stop.clone(),
            );
            let reference_index = Some(reference_index_for_asset(asset).to_owned());
            spawn_kalshi_source_task(
                client,
                asset,
                initial_ticker,
                reference_index,
                sources,
                stop,
                self.private_connection.clone(),
                self.private_failure.clone(),
                self.private_refresh_signal.clone(),
                self.private_event_generation.clone(),
                self.private_event_expectations.clone(),
                self.private_last_frame_at_ns.clone(),
                self.profile.freshness.private_ms,
                self.market_definition.clone(),
            );
        }
    }

    pub fn stop_source_tasks(&self) {
        self.source_stop.store(true, Ordering::Release);
    }

    fn record<I: IntoIterator<Item = String>>(&mut self, events: I) {
        if self.is_selected_profile() {
            return;
        }
        for event in events {
            if let Some(log_tx) = &self.log_tx {
                let _ = log_tx.try_send(format!("{} {event}", wall_clock_ms()));
            }
            if self.events.len() >= 200 {
                self.events.pop_front();
            }
            self.events.push_back(event);
        }
    }
}

fn selected_transition_requires_defer(
    transition: &strategies::executable_leg::LegTransition,
    owner_application_allowed: bool,
    owner_submission_observed: bool,
) -> bool {
    // Release an intent only when it never crossed the serial owner boundary.
    // Once the owner attempted it, a definitive rejection, reconciliation
    // wait, existing order, or zero-fill IOC is execution truth; none may turn
    // an unrelated callback into a duplicate retry. A rate limit has its own
    // measured-backoff path, and a newer causal transition or changed
    // executable ladder can create the next ordinary intent.
    (transition.is_entry() || transition.is_exit())
        && !owner_application_allowed
        && !owner_submission_observed
}

fn selected_rate_limited_retry(
    transition: &strategies::executable_leg::LegTransition,
    owner_submission_observed: bool,
    retry_after_ms: Option<u64>,
) -> Option<(Duration, strategies::executable_leg::LegTransition)> {
    if owner_submission_observed || !(transition.is_entry() || transition.is_exit()) {
        return None;
    }
    Some((
        Duration::from_millis(retry_after_ms?.max(1)),
        transition.clone(),
    ))
}

fn start_log_writer(profile: &BotProfile) -> Result<SyncSender<String>, String> {
    let log_dir = profile.bot_root.join("runtime/logs");
    std::fs::create_dir_all(&log_dir)
        .map_err(|error| format!("log directory could not be created: {error}"))?;
    let log_path = log_dir.join("bot.log");
    let max_bytes = profile.logging.max_bytes;
    let retained_rotations = profile.logging.retained_rotations;
    let (sender, receiver) = mpsc::sync_channel(256);
    std::thread::Builder::new()
        .name(format!("suite-log-{}", profile.stable_id))
        .spawn(move || {
            write_operational_log(&receiver, &log_path, max_bytes, retained_rotations);
        })
        .map_err(|error| format!("log writer could not start: {error}"))?;
    Ok(sender)
}

fn write_operational_log(
    receiver: &mpsc::Receiver<String>,
    path: &Path,
    max_bytes: u64,
    retained_rotations: u8,
) {
    while let Ok(line) = receiver.recv() {
        let bytes = line.as_bytes();
        let line_len = u64::try_from(bytes.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let current_len = std::fs::metadata(path).map_or(0, |metadata| metadata.len());
        if current_len.saturating_add(line_len) > max_bytes {
            rotate_operational_logs(path, retained_rotations);
        }
        let result = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut file| {
                use std::io::Write;
                file.write_all(bytes)?;
                file.write_all(b"\\n")
            });
        if result.is_err() {
            break;
        }
    }
}

fn rotate_operational_logs(path: &Path, retained_rotations: u8) {
    let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    for index in (1..=u32::from(retained_rotations)).rev() {
        let from = if index == 1 {
            path.to_path_buf()
        } else {
            path.with_file_name(format!("{file_name}.{}", index - 1))
        };
        let to = path.with_file_name(format!("{file_name}.{index}"));
        if from.exists() {
            let _ = std::fs::rename(from, to);
        }
    }
}

fn spawn_public_source_tasks(
    asset: bot_domain::Asset,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
) {
    let (coinbase_product, kraken_symbol) = websocket_spot_symbols(asset);
    let _ = std::thread::Builder::new()
        .name(format!("suite-public-{}", asset.display()))
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                tokio::join!(
                    run_coinbase_loop(asset, coinbase_product, sources.clone(), stop.clone()),
                    run_kraken_loop(asset, kraken_symbol, sources, stop),
                );
            });
        });
}

fn websocket_spot_symbols(asset: bot_domain::Asset) -> (&'static str, &'static str) {
    match asset {
        bot_domain::Asset::Btc => ("BTC-USD", "BTC/USD"),
        bot_domain::Asset::Doge => ("DOGE-USD", "DOGE/USD"),
        bot_domain::Asset::Sol => ("SOL-USD", "SOL/USD"),
    }
}

async fn run_coinbase_loop(
    asset: bot_domain::Asset,
    product: &str,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
) {
    let version = Arc::new(AtomicU64::new(0));
    let last_typed_at_ns = Arc::new(AtomicU64::new(monotonic_ns()));
    tokio::join!(
        run_coinbase_websocket_loop(
            asset,
            product,
            sources.clone(),
            stop.clone(),
            version.clone(),
            last_typed_at_ns.clone(),
        ),
        run_coinbase_rest_fallback_loop(asset, product, sources, stop, version, last_typed_at_ns,),
    );
}

async fn run_coinbase_websocket_loop(
    asset: bot_domain::Asset,
    product: &str,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
    last_typed_at_ns: Arc<AtomicU64>,
) {
    let url = "wss://ws-feed.exchange.coinbase.com";
    while !stop.load(Ordering::Acquire) {
        let connection = connect_async(url).await;
        let Ok((mut socket, _)) = connection else {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        let subscription =
            json!({"type":"subscribe","product_ids":[product],"channels":["ticker","heartbeat"]});
        if socket
            .send(Message::Text(subscription.to_string().into()))
            .await
            .is_err()
        {
            continue;
        }
        while let Some(message) = socket.next().await {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let Ok(message) = message else {
                break;
            };
            let payload = match message {
                Message::Text(text) => text.to_string(),
                Message::Binary(bytes) => String::from_utf8(bytes.to_vec()).unwrap_or_default(),
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                Message::Frame(_) => continue,
            };
            let received_at_ns = monotonic_ns();
            if is_coinbase_heartbeat(&payload) {
                publish_source(
                    &sources,
                    transport_heartbeat(
                        "coinbase-spot",
                        asset,
                        received_at_ns,
                        version.load(Ordering::Acquire),
                    ),
                );
            } else if let Some(mut snapshot) = coinbase::decode(&payload, asset, received_at_ns, 0)
            {
                snapshot.version = next_coinbase_version(&version);
                last_typed_at_ns.fetch_max(received_at_ns, Ordering::AcqRel);
                publish_source(&sources, snapshot);
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run_coinbase_rest_fallback_loop(
    asset: bot_domain::Asset,
    product: &str,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
    last_typed_at_ns: Arc<AtomicU64>,
) {
    const SILENCE_NS: u64 = 1_000_000_000;
    let rest_url = format!("https://api.exchange.coinbase.com/products/{product}/ticker");
    let Ok(rest_client) = reqwest::Client::builder()
        .timeout(Duration::from_millis(750))
        .build()
    else {
        return;
    };
    while !stop.load(Ordering::Acquire) {
        tokio::select! {
            () = wait_for_source_stop(stop.clone()) => return,
            () = tokio::time::sleep(Duration::from_millis(250)) => {}
        }
        let request_started_at_ns = monotonic_ns();
        if !coinbase_rest_fallback_due(
            request_started_at_ns,
            last_typed_at_ns.load(Ordering::Acquire),
            SILENCE_NS,
        ) {
            continue;
        }
        let snapshot = tokio::select! {
            () = wait_for_source_stop(stop.clone()) => return,
            snapshot = fetch_coinbase_rest_ticker(&rest_client, &rest_url, asset, 0) => snapshot,
        };
        let Some(mut snapshot) = snapshot else {
            // The 250 ms loop delay plus the request timeout provide bounded
            // backoff without delaying the independent websocket producer.
            continue;
        };
        if !coinbase_rest_response_is_current(
            request_started_at_ns,
            last_typed_at_ns.load(Ordering::Acquire),
        ) {
            continue;
        }
        snapshot.version = next_coinbase_version(&version);
        last_typed_at_ns.fetch_max(snapshot.received_at_ns, Ordering::AcqRel);
        publish_source(&sources, snapshot);
    }
}

fn coinbase_rest_fallback_due(now_ns: u64, last_typed_at_ns: u64, silence_ns: u64) -> bool {
    now_ns.saturating_sub(last_typed_at_ns) >= silence_ns
}

fn coinbase_rest_response_is_current(request_started_at_ns: u64, last_typed_at_ns: u64) -> bool {
    last_typed_at_ns <= request_started_at_ns
}

fn next_coinbase_version(version: &AtomicU64) -> u64 {
    version.fetch_add(1, Ordering::AcqRel).saturating_add(1)
}

async fn wait_for_source_stop(stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn fetch_coinbase_rest_ticker(
    client: &reqwest::Client,
    url: &str,
    asset: bot_domain::Asset,
    version: u64,
) -> Option<SourceSnapshot> {
    let response = client.get(url).send().await.ok()?.error_for_status().ok()?;
    let payload = response.text().await.ok()?;
    coinbase::decode(&payload, asset, monotonic_ns(), version)
}

async fn run_kraken_loop(
    asset: bot_domain::Asset,
    symbol: &str,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
) {
    let url = "wss://ws.kraken.com/v2";
    let mut version = 0_u64;
    while !stop.load(Ordering::Acquire) {
        let connection = connect_async(url).await;
        let Ok((mut socket, _)) = connection else {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        let subscriptions = [
            json!({"method":"subscribe","params":{"channel":"ticker","symbol":[symbol],"event_trigger":"bbo","snapshot":true},"req_id":1}),
            json!({"method":"subscribe","params":{"channel":"trade","symbol":[symbol],"snapshot":false},"req_id":2}),
        ];
        let mut subscribed = true;
        for subscription in subscriptions {
            if socket
                .send(Message::Text(subscription.to_string().into()))
                .await
                .is_err()
            {
                subscribed = false;
                break;
            }
        }
        if !subscribed {
            continue;
        }
        while let Some(message) = socket.next().await {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let Ok(message) = message else {
                break;
            };
            let payload = match message {
                Message::Text(text) => text.to_string(),
                Message::Binary(bytes) => String::from_utf8(bytes.to_vec()).unwrap_or_default(),
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                Message::Frame(_) => continue,
            };
            let received_at_ns = monotonic_ns();
            if let Some(snapshot) =
                kraken::decode(&payload, asset, received_at_ns, version.saturating_add(1))
            {
                version = version.saturating_add(1);
                publish_source(&sources, snapshot);
            } else if is_kraken_heartbeat(&payload) {
                publish_source(
                    &sources,
                    transport_heartbeat("kraken-spot", asset, received_at_ns, version),
                );
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn transport_heartbeat(
    source_id: &str,
    asset: bot_domain::Asset,
    received_at_ns: u64,
    data_version: u64,
) -> SourceSnapshot {
    SourceSnapshot {
        source_id: source_id.to_owned(),
        asset,
        family: bot_domain::SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns,
        version: data_version,
        status: SourceStatus::Ready,
        value: SourceValue::Heartbeat,
    }
}

fn is_coinbase_heartbeat(payload: &str) -> bool {
    serde_json::from_str::<Value>(payload)
        .ok()
        .is_some_and(|value| {
            value.get("type").and_then(Value::as_str) == Some("heartbeat")
                || value.get("channel").and_then(Value::as_str) == Some("heartbeats")
        })
}

fn is_kraken_heartbeat(payload: &str) -> bool {
    serde_json::from_str::<Value>(payload)
        .ok()
        .and_then(|value| value.get("channel")?.as_str().map(str::to_owned))
        .as_deref()
        == Some("heartbeat")
}

fn spawn_market_discovery_task(
    client: Arc<KalshiRestClient>,
    series: String,
    market_definition: Arc<LatestSlot<MarketDefinition>>,
    stop: Arc<AtomicBool>,
) {
    let _ = std::thread::Builder::new()
        .name("suite-market-discovery".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let mut prepared_successor: Option<MarketDefinition> = None;
                while !stop.load(Ordering::Acquire) {
                    let now = wall_clock_ms();
                    if prepared_successor.as_ref().is_some_and(|definition| {
                        definition.open_time_ms <= now
                            && definition
                                .strike
                                .is_some_and(|strike| strike.is_finite() && strike > 0.0)
                    }) && let Some(definition) = prepared_successor.take()
                    {
                        market_definition.publish(definition);
                    }
                    if let Ok(response) = client.discover_markets(&series).await {
                        let now = wall_clock_ms();
                        if let Ok(candidate) = discover_active_market(&response, &series, now) {
                            let current = market_definition.read();
                            let needs_hydration = current.as_ref().is_none_or(|definition| {
                                definition.ticker != candidate.ticker
                                    || definition.liquidity_fees.is_none()
                                    || definition
                                        .strike
                                        .is_none_or(|strike| !strike.is_finite() || strike <= 0.0)
                            });
                            if needs_hydration {
                                let hydration_seed = prepared_successor
                                    .as_ref()
                                    .filter(|definition| definition.ticker == candidate.ticker)
                                    .or_else(|| {
                                        current.as_ref().filter(|definition| {
                                            definition.ticker == candidate.ticker
                                        })
                                    })
                                    .unwrap_or(&candidate)
                                    .clone();
                                if let Ok(definition) = hydrate_market_definition(
                                    client.as_ref(),
                                    &series,
                                    &hydration_seed,
                                )
                                .await
                                {
                                    if definition
                                        .strike
                                        .is_some_and(|strike| strike.is_finite() && strike > 0.0)
                                    {
                                        if prepared_successor.as_ref().is_some_and(|prepared| {
                                            prepared.ticker == definition.ticker
                                        }) {
                                            prepared_successor = None;
                                        }
                                        market_definition.publish(definition);
                                    } else {
                                        prepared_successor = Some(definition);
                                    }
                                }
                            }
                        }
                        if let Ok(Some(candidate)) =
                            discover_successor_market(&response, &series, now)
                        {
                            let already_prepared = prepared_successor
                                .as_ref()
                                .is_some_and(|definition| definition.ticker == candidate.ticker);
                            if !already_prepared
                                && let Ok(definition) =
                                    hydrate_market_definition(client.as_ref(), &series, &candidate)
                                        .await
                            {
                                prepared_successor = Some(definition);
                            }
                        }
                    }
                    let current = market_definition.read();
                    tokio::time::sleep(market_discovery_poll_delay(
                        current.as_ref(),
                        wall_clock_ms(),
                    ))
                    .await;
                }
            });
        });
}

async fn hydrate_market_definition(
    client: &KalshiRestClient,
    series: &str,
    candidate: &MarketDefinition,
) -> Result<MarketDefinition, String> {
    let full_value = client
        .get_market(&candidate.ticker)
        .await
        .map_err(|error| error.to_string())?;
    let market_value = full_value.get("market").unwrap_or(&full_value);
    let mut definition = kalshi_runtime::parse_market_definition(market_value, series)
        .map_err(|error| error.to_string())?;
    if definition.strike.is_none() && definition.open_time_ms <= wall_clock_ms() {
        let settled = client
            .discover_settled_markets(series)
            .await
            .map_err(|error| error.to_string())?;
        kalshi_runtime::install_predecessor_expiration_strike(&mut definition, &settled)
            .map_err(|error| error.to_string())?;
    }
    definition.liquidity_fees = match candidate.liquidity_fees {
        Some(fees) => Some(fees),
        None => Some(
            fetch_fee_schedule_async(
                client,
                &definition.series_ticker,
                definition.event_ticker.as_deref(),
            )
            .await?,
        ),
    };
    Ok(definition)
}

fn market_discovery_poll_delay(
    definition: Option<&MarketDefinition>,
    now_wall_ms: i64,
) -> Duration {
    let Some(definition) = definition else {
        return Duration::from_secs(1);
    };
    let until_close_ms = definition.close_time_ms.saturating_sub(now_wall_ms);
    if until_close_ms <= 0 {
        return Duration::from_millis(100);
    }
    if until_close_ms <= 2_000 {
        return Duration::from_millis(u64::try_from(until_close_ms.clamp(25, 250)).unwrap_or(250));
    }
    if until_close_ms <= 10_000 {
        return Duration::from_secs(1);
    }
    Duration::from_secs(5)
}

fn spawn_kalshi_source_task(
    client: Arc<KalshiRestClient>,
    asset: bot_domain::Asset,
    ticker: Option<String>,
    reference_index: Option<String>,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    private_connection: Arc<AtomicBool>,
    private_failure: Arc<LatestSlot<String>>,
    private_refresh_signal: Arc<AtomicBool>,
    private_event_generation: Arc<AtomicU64>,
    private_event_expectations: Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    private_last_frame_at_ns: Arc<AtomicU64>,
    private_freshness_ms: u64,
    market_definition: Arc<LatestSlot<MarketDefinition>>,
) {
    let _ = std::thread::Builder::new()
        .name(format!("suite-kalshi-{}", asset.display()))
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(run_kalshi_loop(
                client,
                asset,
                ticker,
                reference_index,
                sources,
                stop,
                private_connection,
                private_failure,
                private_refresh_signal,
                private_event_generation,
                private_event_expectations,
                private_last_frame_at_ns,
                private_freshness_ms,
                market_definition,
            ));
        });
}

fn spawn_private_reconcile_task(
    client: Arc<KalshiRestClient>,
    bot_id: String,
    ticker: Option<String>,
    known_exchange_order_ids: Arc<Mutex<Vec<String>>>,
    market_definition: Arc<LatestSlot<MarketDefinition>>,
    account_view: Arc<LatestSlot<ObservedExchangeView>>,
    private_reconcile_ok: Arc<AtomicBool>,
    private_reconciled_at_ns: Arc<AtomicU64>,
    private_event_generation: Arc<AtomicU64>,
    private_reconciled_generation: Arc<AtomicU64>,
    private_event_expectations: Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    refresh_signal: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) {
    let _ = std::thread::Builder::new()
        .name("suite-private-reconcile".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let mut last_refresh = Instant::now();
                let mut definition_version = market_definition.version();
                let mut current_ticker = ticker;
                while !stop.load(Ordering::Acquire) {
                    if market_definition.version() > definition_version {
                        if let Some(definition) = market_definition.read() {
                            current_ticker = Some(definition.ticker);
                        }
                        definition_version = market_definition.version();
                        refresh_signal.store(true, Ordering::Release);
                    }
                    let Some(ticker) = current_ticker.clone() else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    if refresh_signal.swap(false, Ordering::AcqRel)
                        || last_refresh.elapsed() >= Duration::from_secs(2)
                    {
                        let requested_generation = private_event_generation.load(Ordering::Acquire);
                        let known_exchange_order_ids = known_exchange_order_ids
                            .lock()
                            .map_or_else(|_| Vec::new(), |ids| ids.clone());
                        match fetch_exchange_view_async(
                            client.clone(),
                            bot_id.clone(),
                            ticker,
                            known_exchange_order_ids,
                        )
                        .await
                        {
                            Ok(mut observed) => {
                                observed.requested_generation = requested_generation;
                                let reconciled_generation =
                                    private_reconciled_generation.load(Ordering::Acquire);
                                let event_reflected = private_events_are_reflected(
                                    requested_generation,
                                    reconciled_generation,
                                    &private_event_expectations,
                                    &observed,
                                );
                                account_view.publish(observed);
                                private_reconcile_ok.store(true, Ordering::Release);
                                private_reconciled_at_ns.store(monotonic_ns(), Ordering::Release);
                                if event_reflected {
                                    private_reconciled_generation
                                        .store(requested_generation, Ordering::Release);
                                    if let Ok(mut expectations) = private_event_expectations.lock()
                                    {
                                        while expectations.front().is_some_and(|expectation| {
                                            expectation.generation <= requested_generation
                                        }) {
                                            expectations.pop_front();
                                        }
                                    }
                                }
                            }
                            Err(_) => {
                                private_reconcile_ok.store(false, Ordering::Release);
                            }
                        }
                        last_refresh = Instant::now();
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
        });
}

fn spawn_solana_rpc_task(sources: Arc<Mutex<SourceSupervisor>>, stop: Arc<AtomicBool>) {
    let _ = std::thread::Builder::new()
        .name("suite-solana-rpc".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(client) = reqwest::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .user_agent("suite-kalshi-crypto-bot/0.1")
                    .build()
                else {
                    return;
                };
                let mut version = 0_u64;
                let mut tracker = solana_rpc::ProjectionTracker::default();
                let mut previous_priority_fee = None;
                while !stop.load(Ordering::Acquire) {
                    if let Some(response) = fetch_solana_projection(&client).await {
                        version = version.saturating_add(1);
                        let received_at_ns = monotonic_ns();
                        if let Some(snapshot) =
                            tracker.observe(&response.to_string(), received_at_ns, version)
                        {
                            publish_source(&sources, snapshot);
                        }
                        for snapshot in solana_native_snapshots(
                            &response,
                            received_at_ns,
                            version,
                            &mut previous_priority_fee,
                        ) {
                            publish_source(&sources, snapshot);
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            });
        });
}

async fn fetch_solana_projection(client: &reqwest::Client) -> Option<Value> {
    let batch = json!([
        {"jsonrpc":"2.0","id":"processed","method":"getSlot","params":[{"commitment":"processed"}]},
        {"jsonrpc":"2.0","id":"confirmed","method":"getSlot","params":[{"commitment":"confirmed"}]},
        {"jsonrpc":"2.0","id":"finalized","method":"getSlot","params":[{"commitment":"finalized"}]},
        {"jsonrpc":"2.0","id":"leader","method":"getSlotLeader","params":[{"commitment":"processed"}]},
        {"jsonrpc":"2.0","id":"performance","method":"getRecentPerformanceSamples","params":[1]},
        {"jsonrpc":"2.0","id":"priority","method":"getRecentPrioritizationFees","params":[]}
    ]);
    let response = client
        .post("https://api.mainnet-beta.solana.com")
        .json(&batch)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json::<Value>()
        .await
        .ok()?;
    let result = |id: &str| {
        response
            .as_array()?
            .iter()
            .find(|row| row.get("id").and_then(Value::as_str) == Some(id))?
            .get("result")
            .cloned()
    };
    let processed = result("processed")?.as_u64()?;
    let confirmed = result("confirmed")?.as_u64()?;
    let finalized = result("finalized")?.as_u64()?;
    let leader = result("leader").and_then(|value| value.as_str().map(str::to_owned));
    let performance = result("performance")
        .and_then(|value| value.as_array()?.first().cloned())
        .unwrap_or(Value::Null);
    let priority_fees = result("priority").unwrap_or_else(|| Value::Array(Vec::new()));
    Some(json!({"projection": {
        "processed": processed,
        "confirmed": confirmed,
        "finalized": finalized,
        "leader": leader,
        "performance": performance,
        "priority_fees": priority_fees,
    }}))
}

fn solana_native_snapshots(
    response: &Value,
    received_at_ns: u64,
    version: u64,
    previous_priority_fee: &mut Option<f64>,
) -> Vec<SourceSnapshot> {
    let projection = response.get("projection").unwrap_or(&Value::Null);
    let processed = projection
        .get("processed")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let confirmed = projection
        .get("confirmed")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let finalized = projection
        .get("finalized")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let performance = projection.get("performance").unwrap_or(&Value::Null);
    let slots = performance
        .get("numSlots")
        .and_then(Value::as_u64)
        .unwrap_or_default() as f64;
    let period = performance
        .get("samplePeriodSecs")
        .and_then(Value::as_u64)
        .unwrap_or(60) as f64;
    let slot_rate = if period > 0.0 { slots / period } else { 0.0 };
    let leader_present = projection.get("leader").and_then(Value::as_str).is_some();
    let lag = processed.saturating_sub(finalized) as f64;
    let leader_reliability = if leader_present {
        (slot_rate / 2.5).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let leader = SourceSnapshot {
        source_id: "solana-leader-state".to_owned(),
        asset: bot_domain::Asset::Sol,
        family: bot_domain::SourceFamily::SolanaRpc,
        source_time_ms: None,
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Flow {
            signed_intensity: ((slot_rate - 2.5) / 2.5).clamp(-1.0, 1.0),
            impact_efficiency: leader_reliability,
        },
    };
    let mut fees = projection
        .get("priority_fees")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| row.get("prioritizationFee").and_then(Value::as_u64))
        .map(|fee| fee as f64)
        .filter(|fee| fee.is_finite())
        .collect::<Vec<_>>();
    fees.sort_by(f64::total_cmp);
    let priority_fee = fees
        .get(fees.len().saturating_sub(1) / 2)
        .copied()
        .unwrap_or_default();
    let fee_change = previous_priority_fee.map_or(0.0, |prior| {
        ((priority_fee + 1.0) / (prior + 1.0)).ln().clamp(-4.0, 4.0)
    });
    *previous_priority_fee = Some(priority_fee);
    let conflict = SourceSnapshot {
        source_id: "solana-fee-conflict-state".to_owned(),
        asset: bot_domain::Asset::Sol,
        family: bot_domain::SourceFamily::Flow,
        source_time_ms: None,
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Flow {
            signed_intensity: fee_change,
            impact_efficiency: (1.0 / (1.0 + lag / 32.0)).clamp(0.0, 1.0),
        },
    };
    if processed == 0 || confirmed == 0 || finalized == 0 {
        Vec::new()
    } else {
        vec![leader, conflict]
    }
}

fn spawn_solana_route_task(sources: Arc<Mutex<SourceSupervisor>>, stop: Arc<AtomicBool>) {
    let _ = std::thread::Builder::new()
        .name("suite-solana-routes".to_owned())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(client) = reqwest::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .user_agent("suite-kalshi-crypto-bot/0.1")
                    .build()
                else {
                    return;
                };
                let mut version = 0_u64;
                let variants = [
                    ("solana-clmm-route", Some("Orca V2,Raydium CLMM")),
                    ("solana-dlmm-route", Some("Meteora DLMM")),
                    ("route-quotes", None),
                ];
                let mut index = 0_usize;
                while !stop.load(Ordering::Acquire) {
                    let (source_id, dexes) = variants[index % variants.len()];
                    index = index.saturating_add(1);
                    if let Some((rate, capacity, defect)) =
                        fetch_jupiter_route(&client, dexes).await
                    {
                        version = version.saturating_add(1);
                        publish_source(
                            &sources,
                            SourceSnapshot {
                                source_id: source_id.to_owned(),
                                asset: bot_domain::Asset::Sol,
                                family: bot_domain::SourceFamily::Route,
                                source_time_ms: None,
                                received_at_ns: monotonic_ns(),
                                version,
                                status: SourceStatus::Ready,
                                value: SourceValue::Route {
                                    best_margin: rate,
                                    capacity,
                                    defect,
                                },
                            },
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(2_100)).await;
                }
            });
        });
}

async fn fetch_jupiter_route(
    client: &reqwest::Client,
    dexes: Option<&str>,
) -> Option<(f64, f64, f64)> {
    let mut request = client.get("https://api.jup.ag/swap/v1/quote").query(&[
        ("inputMint", "So11111111111111111111111111111111111111112"),
        ("outputMint", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"),
        ("amount", "100000000"),
        ("slippageBps", "50"),
        ("restrictIntermediateTokens", "true"),
        ("instructionVersion", "V2"),
    ]);
    if let Some(dexes) = dexes {
        request = request.query(&[("dexes", dexes)]);
    }
    let payload = request
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json::<Value>()
        .await
        .ok()?;
    decode_jupiter_route(&payload)
}

fn decode_jupiter_route(payload: &Value) -> Option<(f64, f64, f64)> {
    let out_amount = payload.get("outAmount")?.as_str()?.parse::<f64>().ok()?;
    let price_impact = payload
        .get("priceImpactPct")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or_default()
        .abs();
    let input_sol = 0.1;
    let output_usdc = out_amount / 1_000_000.0;
    let rate = output_usdc / input_sol;
    (rate.is_finite() && rate > 0.0).then_some((rate, input_sol, price_impact))
}

async fn run_kalshi_loop(
    client: Arc<KalshiRestClient>,
    asset: bot_domain::Asset,
    initial_ticker: Option<String>,
    reference_index: Option<String>,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    private_connection: Arc<AtomicBool>,
    private_failure: Arc<LatestSlot<String>>,
    private_refresh_signal: Arc<AtomicBool>,
    private_event_generation: Arc<AtomicU64>,
    private_event_expectations: Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    private_last_frame_at_ns: Arc<AtomicU64>,
    private_freshness_ms: u64,
    market_definition: Arc<LatestSlot<MarketDefinition>>,
) {
    let mut version = 0_u64;
    let mut fallback_ticker = initial_ticker;
    while !stop.load(Ordering::Acquire) {
        let ticker = market_definition
            .read()
            .map(|definition| definition.ticker)
            .or_else(|| fallback_ticker.clone());
        let Some(ticker) = ticker else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        fallback_ticker = Some(ticker.clone());
        let subscription = KalshiSubscription {
            ticker: ticker.clone(),
            private: true,
            reference_index: reference_index.clone(),
        };
        private_connection.store(false, Ordering::Release);
        let mut socket = match connect_authenticated(&client, &subscription).await {
            Ok(socket) => socket,
            Err(error) => {
                private_failure.publish(format!("Kalshi WebSocket connection failed: {error}"));
                version = version.saturating_add(1);
                publish_private_status(&sources, asset, SourceStatus::Faulted, version);
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        private_refresh_signal.store(true, Ordering::Release);
        version = version.saturating_add(1);
        publish_private_status(&sources, asset, SourceStatus::Connecting, version);
        let mut book = BookReconciler::default();
        let mut acknowledged_channels = BTreeSet::new();
        let mut orderbook_sid = None;
        let mut command_id = 10_u64;
        let mut snapshot_requested = false;
        let mut ticker_changed = false;
        private_last_frame_at_ns.store(monotonic_ns(), Ordering::Release);
        loop {
            if stop.load(Ordering::Acquire) {
                return;
            }
            if market_definition
                .read()
                .is_some_and(|definition| definition.ticker != ticker)
            {
                ticker_changed = true;
                break;
            }
            let message = match tokio::time::timeout(Duration::from_secs(1), socket.next()).await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(_) => {
                    let definition_changed = market_definition
                        .read()
                        .is_some_and(|definition| definition.ticker != ticker);
                    if definition_changed {
                        ticker_changed = true;
                        break;
                    }
                    if monotonic_ns()
                        .saturating_sub(private_last_frame_at_ns.load(Ordering::Acquire))
                        > private_frame_max_age_ms(private_freshness_ms).saturating_mul(1_000_000)
                    {
                        private_failure.publish(
                            "Kalshi WebSocket stopped delivering frames; reconnecting".to_owned(),
                        );
                        break;
                    }
                    continue;
                }
            };
            let Ok(message) = message else {
                break;
            };
            private_last_frame_at_ns.store(monotonic_ns(), Ordering::Release);
            let payload = match message {
                Message::Text(text) => text.as_bytes().to_vec(),
                Message::Binary(bytes) => bytes.to_vec(),
                Message::Ping(_) | Message::Pong(_) => continue,
                Message::Close(_) => break,
                Message::Frame(_) => continue,
            };
            let Ok(event) = kalshi_runtime::decode_event(&payload) else {
                continue;
            };
            match event {
                KalshiEvent::OrderbookSnapshot(value) => {
                    if parse_snapshot_for_ticker(&value, &ticker)
                        .and_then(|snapshot| book.apply_snapshot(snapshot))
                        .is_ok()
                    {
                        snapshot_requested = false;
                        version = version.saturating_add(1);
                        publish_kalshi_book(&sources, asset, &book, version);
                    } else {
                        invalidate_kalshi_book(&sources, asset, &mut book, &mut version);
                        break;
                    }
                }
                KalshiEvent::OrderbookDelta(value) => {
                    if snapshot_requested {
                        continue;
                    }
                    let applied_delta = kalshi_runtime::parse_delta(&value)
                        .and_then(|delta| book.apply_delta(&delta).map(|applied| (applied, delta)));
                    match applied_delta {
                        Ok((BookApply::Applied, delta)) => {
                            if book.valid {
                                version = version.saturating_add(1);
                                publish_kalshi_book(&sources, asset, &book, version);
                                let received_at_ns = monotonic_ns();
                                publish_ordered_source(
                                    &sources,
                                    SourceSnapshot {
                                        source_id: "kalshi-active-book-delta".to_owned(),
                                        asset,
                                        family: bot_domain::SourceFamily::Kalshi,
                                        source_time_ms: value.get("ts_ms").and_then(Value::as_i64),
                                        received_at_ns,
                                        version,
                                        status: SourceStatus::Ready,
                                        value: SourceValue::KalshiBookDelta {
                                            outcome: delta.outcome,
                                            price: delta.price,
                                            quantity_delta: delta.quantity_delta,
                                            sequence: delta.sequence,
                                            book: book.book.clone(),
                                        },
                                    },
                                );
                            }
                        }
                        Ok((BookApply::Duplicate, _)) => {}
                        Ok((BookApply::NeedsSnapshot { .. }, _)) | Err(_) => {
                            invalidate_kalshi_book(&sources, asset, &mut book, &mut version);
                            let Some(sid) = orderbook_sid else {
                                break;
                            };
                            command_id = command_id.saturating_add(1);
                            let request = orderbook_snapshot_request(command_id, sid, &ticker);
                            if socket
                                .send(Message::Text(request.to_string().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            snapshot_requested = true;
                        }
                    }
                }
                KalshiEvent::OfficialReference(value) => {
                    if let Some(reference) = official_reference_snapshot(
                        asset,
                        &value,
                        monotonic_ns(),
                        version.saturating_add(1),
                    ) {
                        version = version.saturating_add(1);
                        publish_source(&sources, reference);
                    }
                }
                KalshiEvent::Trade(value) => {
                    if let Ok(trade) = kalshi_runtime::parse_trade(&value)
                        && trade.ticker == ticker
                    {
                        version = version.saturating_add(1);
                        publish_ordered_source(
                            &sources,
                            SourceSnapshot {
                                source_id: "kalshi-active-trade".to_owned(),
                                asset,
                                family: bot_domain::SourceFamily::Kalshi,
                                source_time_ms: trade.source_time_ms,
                                received_at_ns: monotonic_ns(),
                                version,
                                status: SourceStatus::Ready,
                                value: SourceValue::KalshiTrade {
                                    trade_id: trade.trade_id,
                                    outcome: trade.outcome,
                                    aggressor: trade.aggressor,
                                    price: trade.price,
                                    quantity: trade.quantity,
                                    sequence: trade.sequence,
                                },
                            },
                        );
                    }
                }
                KalshiEvent::Fill(value) => {
                    publish_private_event(
                        &sources,
                        &private_refresh_signal,
                        &private_event_generation,
                        &private_event_expectations,
                        "fill",
                        &value,
                    );
                    version = version.saturating_add(1);
                    publish_source(
                        &sources,
                        SourceSnapshot {
                            source_id: "kalshi-private-account".to_owned(),
                            asset,
                            family: bot_domain::SourceFamily::Kalshi,
                            source_time_ms: Some(wall_clock_ms()),
                            received_at_ns: monotonic_ns(),
                            version,
                            status: SourceStatus::Ready,
                            value: SourceValue::Heartbeat,
                        },
                    );
                }
                KalshiEvent::UserOrder(value) => {
                    publish_private_event(
                        &sources,
                        &private_refresh_signal,
                        &private_event_generation,
                        &private_event_expectations,
                        "user_order",
                        &value,
                    );
                    version = version.saturating_add(1);
                    publish_source(
                        &sources,
                        SourceSnapshot {
                            source_id: "kalshi-private-account".to_owned(),
                            asset,
                            family: bot_domain::SourceFamily::Kalshi,
                            source_time_ms: Some(wall_clock_ms()),
                            received_at_ns: monotonic_ns(),
                            version,
                            status: SourceStatus::Ready,
                            value: SourceValue::Heartbeat,
                        },
                    );
                }
                KalshiEvent::Position(value) => {
                    publish_private_event(
                        &sources,
                        &private_refresh_signal,
                        &private_event_generation,
                        &private_event_expectations,
                        "market_position",
                        &value,
                    );
                    version = version.saturating_add(1);
                    publish_source(
                        &sources,
                        SourceSnapshot {
                            source_id: "kalshi-private-account".to_owned(),
                            asset,
                            family: bot_domain::SourceFamily::Kalshi,
                            source_time_ms: Some(wall_clock_ms()),
                            received_at_ns: monotonic_ns(),
                            version,
                            status: SourceStatus::Ready,
                            value: SourceValue::Heartbeat,
                        },
                    );
                }
                KalshiEvent::Subscribed(value) => {
                    if let Some(channel) = value
                        .get("msg")
                        .and_then(|message| message.get("channel"))
                        .and_then(Value::as_str)
                    {
                        acknowledged_channels.insert(channel.to_owned());
                        if channel == "orderbook_delta" {
                            orderbook_sid = value
                                .get("msg")
                                .and_then(|message| message.get("sid"))
                                .and_then(Value::as_u64);
                        }
                    }
                    let private_ready =
                        ["orderbook_delta", "user_orders", "fill", "market_positions"]
                            .into_iter()
                            .all(|channel| acknowledged_channels.contains(channel));
                    private_connection.store(private_ready, Ordering::Release);
                    if private_ready {
                        private_refresh_signal.store(true, Ordering::Release);
                    }
                    version = version.saturating_add(1);
                    publish_private_status(
                        &sources,
                        asset,
                        if private_ready {
                            SourceStatus::Ready
                        } else {
                            SourceStatus::Connecting
                        },
                        version,
                    );
                }
                KalshiEvent::ProtocolError(value) => {
                    private_failure.publish(protocol_error_summary(&value));
                    break;
                }
                KalshiEvent::Heartbeat => {
                    refresh_kalshi_book_on_heartbeat(&sources, asset, &book, &mut version);
                }
                KalshiEvent::Other(_) => {}
            }
        }
        invalidate_kalshi_book(&sources, asset, &mut book, &mut version);
        private_connection.store(false, Ordering::Release);
        version = version.saturating_add(1);
        publish_private_status(&sources, asset, SourceStatus::Faulted, version);
        if !ticker_changed {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

fn protocol_error_summary(value: &Value) -> String {
    let message = value.get("msg").unwrap_or(value);
    let code = message
        .get("code")
        .map_or_else(|| "unknown".to_owned(), Value::to_string);
    let detail = message
        .get("msg")
        .or_else(|| message.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("unknown protocol error");
    format!("Kalshi WebSocket protocol error {code}: {detail}")
}

fn publish_private_status(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: bot_domain::Asset,
    status: SourceStatus,
    version: u64,
) {
    publish_source(
        sources,
        SourceSnapshot {
            source_id: "kalshi-private-account".to_owned(),
            asset,
            family: bot_domain::SourceFamily::Kalshi,
            source_time_ms: Some(wall_clock_ms()),
            received_at_ns: monotonic_ns(),
            version,
            status,
            value: SourceValue::Heartbeat,
        },
    );
}

fn publish_private_event(
    sources: &Arc<Mutex<SourceSupervisor>>,
    refresh_signal: &Arc<AtomicBool>,
    private_event_generation: &Arc<AtomicU64>,
    private_event_expectations: &Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    kind: &str,
    value: &Value,
) {
    let generation = private_event_generation
        .fetch_add(1, Ordering::AcqRel)
        .saturating_add(1);
    if let Ok(mut expectations) = private_event_expectations.lock()
        && expectations.len() < 256
    {
        expectations.push_back(PrivateEventExpectation {
            generation,
            evidence: expected_private_event(kind, value),
        });
    }
    if let Ok(mut supervisor) = sources.lock() {
        let _ = supervisor.push_private(PrivateEvent {
            source_id: "kalshi-private-account".to_owned(),
            kind: kind.to_owned(),
            identity: private_identity(value),
            received_at_ns: monotonic_ns(),
        });
    }
    refresh_signal.store(true, Ordering::Release);
}

fn expected_private_event(kind: &str, value: &Value) -> ExpectedPrivateEvent {
    if kind == "market_position" {
        return value
            .get("position_fp")
            .or_else(|| value.get("position"))
            .and_then(|position| {
                let text = position
                    .as_str()
                    .map_or_else(|| position.to_string(), ToOwned::to_owned);
                bot_domain::QuantityCenticontracts::from_decimal(&text).ok()
            })
            .map_or(
                ExpectedPrivateEvent::Unverifiable,
                ExpectedPrivateEvent::Position,
            );
    }
    let identity = private_identity(value);
    if identity == "unknown" {
        ExpectedPrivateEvent::Unverifiable
    } else {
        ExpectedPrivateEvent::Identity(identity)
    }
}

fn private_identity(value: &Value) -> String {
    [
        "trade_id",
        "fill_id",
        "order_id",
        "client_order_id",
        "market_ticker",
    ]
    .into_iter()
    .find_map(|field| value.get(field).and_then(Value::as_str))
    .unwrap_or("unknown")
    .to_owned()
}

fn publish_kalshi_book(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: bot_domain::Asset,
    book: &BookReconciler,
    version: u64,
) {
    publish_kalshi_book_status(sources, asset, book, version, SourceStatus::Ready);
}

fn refresh_kalshi_book_on_heartbeat(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: bot_domain::Asset,
    book: &BookReconciler,
    version: &mut u64,
) -> bool {
    if !book.valid {
        return false;
    }
    // A heartbeat on the same ordered subscription proves transport liveness
    // while the absence of a delta means the last reconciled ladder is still
    // the current known ladder. Refresh only the source envelope: the embedded
    // book version is unchanged, so the structural controller cannot mistake
    // liveness for a price/depth event.
    *version = (*version).saturating_add(1);
    publish_kalshi_book(sources, asset, book, *version);
    true
}

fn invalidate_kalshi_book(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: bot_domain::Asset,
    book: &mut BookReconciler,
    version: &mut u64,
) {
    book.restore_after_gap();
    *version = version.saturating_add(1);
    publish_kalshi_book_status(sources, asset, book, *version, SourceStatus::Stale);
    publish_ordered_source(
        sources,
        SourceSnapshot {
            source_id: "kalshi-active-book-reset".to_owned(),
            asset,
            family: bot_domain::SourceFamily::Kalshi,
            source_time_ms: Some(wall_clock_ms()),
            received_at_ns: monotonic_ns(),
            version: *version,
            status: SourceStatus::Ready,
            value: SourceValue::KalshiBookReset,
        },
    );
}

fn publish_kalshi_book_status(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: bot_domain::Asset,
    book: &BookReconciler,
    version: u64,
    status: SourceStatus,
) {
    publish_source(
        sources,
        SourceSnapshot {
            source_id: "kalshi-active-market".to_owned(),
            asset,
            family: bot_domain::SourceFamily::Kalshi,
            source_time_ms: Some(wall_clock_ms()),
            received_at_ns: monotonic_ns(),
            version,
            status,
            value: SourceValue::KalshiBook {
                book: book.book.clone(),
            },
        },
    );
}

fn official_reference_snapshot(
    asset: bot_domain::Asset,
    value: &Value,
    received_at_ns: u64,
    version: u64,
) -> Option<SourceSnapshot> {
    let nested_data = value
        .get("data")
        .and_then(Value::as_str)
        .and_then(|payload| serde_json::from_str::<Value>(payload).ok());
    let index_id = value
        .get("index_id")
        .or_else(|| nested_data.as_ref().and_then(|data| data.get("id")))
        .and_then(Value::as_str)?;
    if index_id != reference_index_for_asset(asset) {
        return None;
    }
    let reference = [
        "value",
        "value_dollars",
        "index_value",
        "price",
        "value_usd",
    ]
    .into_iter()
    .find_map(|key| {
        value
            .get(key)
            .and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()))
    })
    .or_else(|| {
        nested_data
            .as_ref()?
            .get("value")
            .and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()))
    })
    .or_else(|| {
        value
            .get("avg_60s_data")?
            .get("value")?
            .as_str()?
            .parse()
            .ok()
    })?;
    if !reference.is_finite() || reference <= 0.0 {
        return None;
    }
    let final_window = value
        .get("last_60s_windowed_average_15min")
        .filter(|window| window.is_object());
    let window_average = final_window
        .and_then(|window| window.get("value"))
        .and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()));
    let window_count = final_window
        .and_then(|window| window.get("window_size"))
        .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()))
        .and_then(|count| u32::try_from(count).ok());
    if window_average.is_some_and(|average| !average.is_finite() || average <= 0.0)
        || window_average.is_some() != window_count.is_some()
        || window_count.is_some_and(|count| count > 60)
    {
        return None;
    }
    Some(SourceSnapshot {
        source_id: "settlement-reference-state".to_owned(),
        asset,
        family: bot_domain::SourceFamily::OfficialReference,
        source_time_ms: value
            .get("received_at")
            .or_else(|| value.get("ts_ms"))
            .or_else(|| nested_data.as_ref().and_then(|data| data.get("time")))
            .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok())),
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Reference {
            value: reference,
            official: true,
            window_average,
            window_count,
        },
    })
}

fn reference_index_for_asset(asset: bot_domain::Asset) -> &'static str {
    match asset {
        bot_domain::Asset::Btc => "BRTI",
        bot_domain::Asset::Doge => "DOGEUSD_RTI",
        bot_domain::Asset::Sol => "SOLUSD_RTI",
    }
}

fn publish_source(sources: &Arc<Mutex<SourceSupervisor>>, snapshot: SourceSnapshot) {
    if let Ok(mut sources) = sources.lock() {
        sources.publish(snapshot);
    }
}

fn publish_ordered_source(sources: &Arc<Mutex<SourceSupervisor>>, snapshot: SourceSnapshot) {
    if let Ok(mut sources) = sources.lock() {
        let _ = sources.publish_ordered(snapshot);
    }
}

fn default_order_percent() -> String {
    "1".to_owned()
}

fn load_allocation_settings(profile: &BotProfile) -> Result<AllocationSettings, SessionError> {
    let path = profile.bot_root.join("runtime/settings.toml");
    if !path.exists() {
        return Ok(profile.allocation_settings());
    }
    let text = std::fs::read_to_string(path)
        .map_err(|error| SessionError::Runtime(format!("settings could not be read: {error}")))?;
    let settings: RuntimeSettings = toml::from_str(&text)
        .map_err(|error| SessionError::Runtime(format!("settings are invalid: {error}")))?;
    let fixed_amount = MoneyMicros::from_decimal(&settings.preferred_order_funds)?;
    let percent = PercentMicros::from_decimal(&settings.preferred_order_percent)?;
    if fixed_amount.raw() <= 0 || percent.raw() <= 0 || percent.raw() > 100_000_000 {
        return Err(SessionError::Runtime(
            "runtime allocation settings are outside their exact positive domain".to_owned(),
        ));
    }
    Ok(AllocationSettings {
        mode: settings.allocation_mode,
        fixed_amount,
        percent,
        rounding: settings.quantity_rounding,
    })
}

fn persist_allocation_settings(
    profile: &BotProfile,
    allocation: AllocationSettings,
) -> Result<(), SessionError> {
    let runtime = profile.bot_root.join("runtime");
    std::fs::create_dir_all(&runtime).map_err(|error| {
        SessionError::Runtime(format!("runtime directory could not be created: {error}"))
    })?;
    let settings = toml::to_string(&RuntimeSettings {
        allocation_mode: allocation.mode,
        preferred_order_funds: allocation.fixed_amount.to_decimal(),
        preferred_order_percent: allocation.percent.to_decimal(),
        quantity_rounding: allocation.rounding,
    })
    .map_err(|error| SessionError::Runtime(format!("settings could not be serialized: {error}")))?;
    let temporary = runtime.join(format!(".settings.{}.tmp", std::process::id()));
    std::fs::write(&temporary, settings).map_err(|error| {
        SessionError::Runtime(format!("settings could not be written: {error}"))
    })?;
    std::fs::rename(&temporary, runtime.join("settings.toml"))
        .map_err(|error| SessionError::Runtime(format!("settings could not be committed: {error}")))
}

fn initialize_read_path(
    profile: &BotProfile,
    market: &mut CausalMarketState,
    owner: &mut ExecutionOwner<RestGateway>,
    credentials_ready: bool,
    fake: bool,
    events: &mut VecDeque<String>,
) -> (bool, bool, Option<MarketDefinition>) {
    let received_at_ns = monotonic_ns();
    let client = owner.gateway.client.clone();
    let definition = if fake {
        Some(fake_market_definition(profile.asset))
    } else {
        let discovery = run_async(client.discover_markets(&profile.series_ticker));
        match discovery {
            Ok(value) => {
                match discover_active_market(&value, &profile.series_ticker, wall_clock_ms()) {
                    Ok(discovered) => match run_async(client.get_market(&discovered.ticker)) {
                        Ok(full_value) => {
                            let market_value = full_value.get("market").unwrap_or(&full_value);
                            match kalshi_runtime::parse_market_definition(
                                market_value,
                                &profile.series_ticker,
                            ) {
                                Ok(mut full_definition) => {
                                    if full_definition.strike.is_none()
                                        && let Ok(settled) = run_async(
                                            client.discover_settled_markets(&profile.series_ticker),
                                        )
                                    {
                                        let _ =
                                            kalshi_runtime::install_predecessor_expiration_strike(
                                                &mut full_definition,
                                                &settled,
                                            );
                                    }
                                    Some(full_definition)
                                }
                                Err(error) => {
                                    events.push_back(format!(
                                        "active market definition malformed: {error}"
                                    ));
                                    None
                                }
                            }
                        }
                        Err(error) => {
                            events.push_back(format!(
                                "active market definition request failed: {error}"
                            ));
                            None
                        }
                    },
                    Err(error) => {
                        events.push_back(format!("active market discovery failed: {error}"));
                        None
                    }
                }
            }
            Err(error) => {
                events.push_back(format!("active market request failed: {error}"));
                None
            }
        }
    };

    let Some(mut definition) = definition else {
        return (false, fake, None);
    };
    let fee_ready = if fake {
        let fees = definition.liquidity_fees.unwrap_or_default();
        definition.liquidity_fees = Some(fees);
        owner.fees = fees.taker;
        owner.maker_fees = fees.maker;
        true
    } else {
        match fetch_fee_schedule(
            &client,
            &definition.series_ticker,
            definition.event_ticker.as_deref(),
        ) {
            Ok(fees) => {
                definition.liquidity_fees = Some(fees);
                owner.fees = fees.taker;
                owner.maker_fees = fees.maker;
                true
            }
            Err(error) => {
                events.push_back(format!("exchange fee metadata unavailable: {error}"));
                false
            }
        }
    };
    owner.ticker.clone_from(&definition.ticker);
    owner.quantity_step = bot_domain::QuantityCenticontracts::from_raw(
        definition.fractional.quantity_step_raw.max(1),
    );
    market.quantity_step = owner.quantity_step;
    market.fractional_trading_enabled = definition.fractional.enabled;
    owner.set_price_ranges(definition.price_ranges.clone());
    market.active_ticker = Some(definition.ticker.clone());
    market.open_time_ms = Some(local_instant_ms(definition.open_time_ms));
    market.close_time_ms = Some(local_deadline_ms(definition.close_time_ms));
    market.strike = definition.strike;
    market.settlement_decimals = definition.settlement_decimals;
    market.equality_resolves_yes = definition.equality_resolves_yes;

    let orderbook = if fake {
        Ok(
            json!({"ticker": definition.ticker, "seq": 1, "orderbook_fp": {"yes_dollars": [["0.40", "100.00"]], "no_dollars": [["0.60", "100.00"]]}}),
        )
    } else {
        run_async(client.get_orderbook(&definition.ticker)).map_err(|error| error.to_string())
    };
    let book_ok = match orderbook {
        Ok(value) => match parse_snapshot_for_ticker(&value, &definition.ticker) {
            Ok(snapshot) => {
                let mut reconciler = BookReconciler::default();
                match reconciler.apply_snapshot(snapshot) {
                    Ok(_) => {
                        let book = reconciler.book;
                        market.publish(SourceSnapshot {
                            source_id: "kalshi-active-market".to_owned(),
                            asset: profile.asset,
                            family: bot_domain::SourceFamily::Kalshi,
                            source_time_ms: Some(wall_clock_ms()),
                            received_at_ns,
                            version: 1,
                            status: SourceStatus::Ready,
                            value: SourceValue::KalshiBook { book: book.clone() },
                        });
                        for outcome in [bot_domain::Outcome::Yes, bot_domain::Outcome::No] {
                            if let Some(level) = book.best_wire_bid(outcome) {
                                owner.set_liquidation_price(outcome, level.price);
                            }
                        }
                        true
                    }
                    Err(error) => {
                        events.push_back(format!("active market book rejected: {error}"));
                        false
                    }
                }
            }
            Err(error) => {
                events.push_back(format!("active market book malformed: {error}"));
                false
            }
        },
        Err(error) => {
            events.push_back(format!("active market book request failed: {error}"));
            false
        }
    };

    let public_sources = if fake {
        fake_public_sources(profile.asset, received_at_ns)
    } else {
        fetch_public_sources(profile.asset, received_at_ns)
    };
    for snapshot in public_sources.into_iter().flatten() {
        market.publish(snapshot);
    }
    if let Some(reference) = provisional_reference(market, received_at_ns, fake) {
        market.publish(reference);
    }

    let mut private_ready = fake;
    if credentials_ready {
        match owner
            .gateway
            .refresh(&profile.stable_id, &definition.ticker)
        {
            Ok(view) => {
                owner.sync_exchange_view(view);
                private_ready = true;
                market.publish(SourceSnapshot {
                    source_id: "kalshi-private-account".to_owned(),
                    asset: profile.asset,
                    family: bot_domain::SourceFamily::Kalshi,
                    source_time_ms: Some(wall_clock_ms()),
                    received_at_ns,
                    version: 1,
                    status: SourceStatus::Ready,
                    value: SourceValue::Heartbeat,
                });
            }
            Err(error) => {
                events.push_back(format!("private account reconciliation failed: {error}"));
            }
        }
    }
    if profile
        .mandatory_sources
        .iter()
        .any(|source| source == "solana-mainnet-rpc")
    {
        let snapshot = if fake {
            Some(fake_solana_source(received_at_ns))
        } else {
            fetch_solana_source(received_at_ns)
        };
        if let Some(snapshot) = snapshot {
            market.publish(snapshot);
        }
    }
    let source_ready = fee_ready
        && book_ok
        && usable_market_strike(market)
        && mandatory_public_sources_ready(market, profile, received_at_ns);
    if source_ready {
        events.push_back(
            "live public market and spot read path ready; trading starts Off".to_owned(),
        );
    }
    (source_ready, private_ready, Some(definition))
}

fn reset_market_interval_sources(
    market: &mut CausalMarketState,
    supervisor: &Arc<Mutex<SourceSupervisor>>,
) {
    const CONTRACT_LOCAL_SOURCES: [&str; 5] = [
        "kalshi-active-market",
        "kalshi-active-trade",
        "kalshi-active-book-delta",
        "kalshi-active-book-reset",
        "settlement-reference-state",
    ];

    market.kalshi_book = bot_domain::ExecutableBook::default();
    for source_id in CONTRACT_LOCAL_SOURCES {
        market.sources.remove(source_id);
        market.source_publication_ns.remove(source_id);
    }
    market.reference_value = None;
    market.reference_official = false;
    market.reference_window_average = None;
    market.reference_window_count = None;
    if let Ok(mut supervisor) = supervisor.lock() {
        for source_id in CONTRACT_LOCAL_SOURCES {
            supervisor.remove(source_id);
        }
    }
}

fn discard_unattributed_contract_local_events(events: &mut Vec<SourceSnapshot>) {
    // These wire values intentionally use stable "active market" source IDs
    // and do not carry a ticker. Once a successor is installed, any such event
    // drained before that boundary cannot be attributed safely to either
    // contract. Discard only contract-local Kalshi events; external crypto
    // events remain causal inputs across the fifteen-minute boundary.
    events.retain(|snapshot| {
        !matches!(
            &snapshot.value,
            SourceValue::KalshiTrade { .. }
                | SourceValue::KalshiBookDelta { .. }
                | SourceValue::KalshiBookReset
        )
    });
}

fn fetch_fee_schedule(
    client: &Arc<KalshiRestClient>,
    series_ticker: &str,
    event_ticker: Option<&str>,
) -> Result<kalshi_runtime::LiquidityFeeSchedule, String> {
    run_async(fetch_fee_schedule_async(
        client.as_ref(),
        series_ticker,
        event_ticker,
    ))
}

async fn fetch_fee_schedule_async(
    client: &KalshiRestClient,
    series_ticker: &str,
    event_ticker: Option<&str>,
) -> Result<kalshi_runtime::LiquidityFeeSchedule, String> {
    let series = client
        .get_series(series_ticker)
        .await
        .map_err(|error| error.to_string())?;
    let event = match event_ticker {
        Some(ticker) => Some(
            client
                .get_event(ticker)
                .await
                .map_err(|error| error.to_string())?,
        ),
        None => None,
    };
    liquidity_fee_schedule_from_metadata(&series, event.as_ref()).map_err(|error| error.to_string())
}

fn fake_market_definition(asset: bot_domain::Asset) -> MarketDefinition {
    let start = bot_domain::PriceMicros::from_decimal("0").expect("constant fake range start");
    let end = bot_domain::PriceMicros::from_decimal("1").expect("constant fake range end");
    let tick = bot_domain::PriceMicros::from_decimal("0.01").expect("constant fake range tick");
    MarketDefinition {
        series_ticker: asset.series().to_owned(),
        ticker: format!("{}-FAKE", asset.series()),
        event_ticker: None,
        open_time_ms: wall_clock_ms().saturating_sub(1_000),
        close_time_ms: wall_clock_ms().saturating_add(900_000),
        strike: Some(match asset {
            bot_domain::Asset::Btc => 100_000.0,
            bot_domain::Asset::Doge => 0.1,
            bot_domain::Asset::Sol => 150.0,
        }),
        settlement_decimals: match asset {
            bot_domain::Asset::Btc => 2,
            bot_domain::Asset::Doge => 7,
            bot_domain::Asset::Sol => 4,
        },
        equality_resolves_yes: true,
        price_ranges: bot_domain::PriceRangeSet::new(vec![
            bot_domain::PriceRange::new(start, end, tick).expect("constant fake price range"),
        ])
        .expect("constant fake price range set"),
        fractional: FractionalCapability {
            enabled: true,
            quantity_step_raw: 1,
        },
        liquidity_fees: Some(kalshi_runtime::LiquidityFeeSchedule::default()),
        rules: Value::Null,
    }
}

fn fake_public_sources(
    asset: bot_domain::Asset,
    received_at_ns: u64,
) -> [Option<SourceSnapshot>; 2] {
    let price = match asset {
        bot_domain::Asset::Btc => 100_000.0,
        bot_domain::Asset::Doge => 0.1,
        bot_domain::Asset::Sol => 150.0,
    };
    [
        Some(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset,
            family: bot_domain::SourceFamily::Spot,
            source_time_ms: Some(wall_clock_ms()),
            received_at_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: Some(price),
                ask: Some(price),
                signed_flow: 0.0,
            },
        }),
        Some(SourceSnapshot {
            source_id: "kraken-spot".to_owned(),
            asset,
            family: bot_domain::SourceFamily::Spot,
            source_time_ms: Some(wall_clock_ms()),
            received_at_ns,
            version: 1,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: Some(price),
                ask: Some(price),
                signed_flow: 0.0,
            },
        }),
    ]
}

fn fake_solana_source(received_at_ns: u64) -> SourceSnapshot {
    SourceSnapshot {
        source_id: "solana-mainnet-rpc".to_owned(),
        asset: bot_domain::Asset::Sol,
        family: bot_domain::SourceFamily::SolanaRpc,
        source_time_ms: None,
        received_at_ns,
        version: 1,
        status: SourceStatus::Ready,
        value: SourceValue::Rpc {
            processed_slot: 1,
            confirmed_slot: 1,
            finalized_slot: 1,
            commitment: 1.0,
            fork_epoch: 0,
        },
    }
}

fn refresh_simulation_public_sources(
    market: &CausalMarketState,
    supervisor: &Arc<Mutex<SourceSupervisor>>,
    received_at_ns: u64,
) {
    let source_time_ms = wall_clock_ms();
    let mut refreshed = market
        .sources
        .values()
        .filter(|snapshot| {
            matches!(
                snapshot.source_id.as_str(),
                "kalshi-active-market"
                    | "coinbase-spot"
                    | "kraken-spot"
                    | "settlement-reference-state"
                    | "solana-mainnet-rpc"
            )
        })
        .cloned()
        .collect::<Vec<_>>();
    for snapshot in &mut refreshed {
        snapshot.received_at_ns = received_at_ns;
        snapshot.version = snapshot.version.saturating_add(1);
        if !matches!(snapshot.value, SourceValue::Rpc { .. }) {
            snapshot.source_time_ms = Some(source_time_ms);
        }
        if let SourceValue::Rpc {
            processed_slot,
            confirmed_slot,
            finalized_slot,
            ..
        } = &mut snapshot.value
        {
            *processed_slot = processed_slot.saturating_add(3);
            *confirmed_slot = processed_slot.saturating_sub(1);
            *finalized_slot = processed_slot.saturating_sub(2);
        }
    }
    for snapshot in refreshed {
        publish_source(supervisor, snapshot);
    }
}

fn fetch_solana_source(received_at_ns: u64) -> Option<SourceSnapshot> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent("suite-kalshi-crypto-bot/0.1")
        .build()
        .ok()?;
    let payload = run_async(fetch_solana_projection(&client))?;
    solana_rpc::decode(&payload.to_string(), received_at_ns, 1)
}

fn fetch_public_sources(
    asset: bot_domain::Asset,
    received_at_ns: u64,
) -> [Option<SourceSnapshot>; 2] {
    let (coinbase_symbol, kraken_symbol) = match asset {
        bot_domain::Asset::Btc => ("BTC-USD", "XBTUSD"),
        bot_domain::Asset::Doge => ("DOGE-USD", "DOGEUSD"),
        bot_domain::Asset::Sol => ("SOL-USD", "SOLUSD"),
    };
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .user_agent("suite-kalshi-crypto-bot/0.1")
        .build()
    else {
        return [None, None];
    };
    let coinbase_url =
        format!("https://api.exchange.coinbase.com/products/{coinbase_symbol}/ticker");
    let kraken_url = format!("https://api.kraken.com/0/public/Ticker?pair={kraken_symbol}");
    let responses = run_async(async {
        tokio::join!(
            async {
                client
                    .get(coinbase_url)
                    .send()
                    .await
                    .ok()?
                    .text()
                    .await
                    .ok()
            },
            async { client.get(kraken_url).send().await.ok()?.text().await.ok() },
        )
    });
    [
        responses
            .0
            .and_then(|payload| coinbase::decode(&payload, asset, received_at_ns, 1)),
        responses
            .1
            .and_then(|payload| kraken::decode(&payload, asset, received_at_ns, 1)),
    ]
}

fn provisional_reference(
    market: &CausalMarketState,
    received_at_ns: u64,
    official_fixture: bool,
) -> Option<SourceSnapshot> {
    let prices = ["coinbase-spot", "kraken-spot"]
        .into_iter()
        .filter_map(
            |source_id| match market.sources.get(source_id).map(|source| &source.value) {
                Some(SourceValue::Spot { price, .. }) => Some(*price),
                _ => None,
            },
        )
        .collect::<Vec<_>>();
    let value = match prices.as_slice() {
        [] => return None,
        values => values.iter().sum::<f64>() / values.len() as f64,
    };
    Some(SourceSnapshot {
        source_id: "settlement-reference-state".to_owned(),
        asset: market.asset,
        family: bot_domain::SourceFamily::OfficialReference,
        source_time_ms: None,
        received_at_ns,
        version: 1,
        status: SourceStatus::Ready,
        value: SourceValue::Reference {
            value,
            official: official_fixture,
            window_average: None,
            window_count: None,
        },
    })
}

fn mandatory_public_sources_ready(
    market: &CausalMarketState,
    profile: &BotProfile,
    now_ns: u64,
) -> bool {
    profile
        .mandatory_sources
        .iter()
        .filter(|source_id| source_id.as_str() != "kalshi-private-account")
        .all(|source_id| {
            market.sources.get(source_id).is_some_and(|source| {
                source_ready(source)
                    && source.age_ms(now_ns) <= source_freshness_ms(profile, source_id)
                    && (source_id != "settlement-reference-state"
                        || matches!(source.value, SourceValue::Reference { official: true, .. }))
            })
        })
}

fn usable_market_strike(market: &CausalMarketState) -> bool {
    market
        .strike
        .is_some_and(|strike| strike.is_finite() && strike > 0.0)
}

fn private_reconciliation_is_ready(
    reconcile_ok: bool,
    now_ns: u64,
    reconciled_at_ns: u64,
    max_age_ms: u64,
    private_event_generation: u64,
    private_reconciled_generation: u64,
) -> bool {
    reconcile_ok
        && now_ns.saturating_sub(reconciled_at_ns) <= max_age_ms.saturating_mul(1_000_000)
        && private_reconciled_generation >= private_event_generation
}

fn defer_private_warming_flat(
    side: bot_domain::TargetSide,
    private_truth_only_warming: bool,
    has_owned_residual: bool,
) -> bool {
    side == bot_domain::TargetSide::Flat && private_truth_only_warming && has_owned_residual
}

fn stale_entry_requires_cancel(
    decision_stale: bool,
    side: bot_domain::TargetSide,
    position_is_flat: bool,
    selected_leg_controller: bool,
) -> bool {
    !selected_leg_controller
        && decision_stale
        && side != bot_domain::TargetSide::Flat
        && position_is_flat
}

// Each boolean is an independently observed fact from exchange/runtime state;
// an aggregate enum would make valid combinations harder to inspect.
#[allow(clippy::fn_params_excessive_bools)]
fn close_boundary_requires_evaluation(
    closing: bool,
    selected_close_boundary_was_active: bool,
    selected_leg_controller: bool,
    current_side: bot_domain::TargetSide,
    has_owned_residual: bool,
) -> bool {
    if !closing {
        return false;
    }
    if selected_leg_controller {
        return !selected_close_boundary_was_active && has_owned_residual;
    }
    current_side != bot_domain::TargetSide::Flat
}

fn private_events_are_reflected(
    requested_generation: u64,
    reconciled_generation: u64,
    expectations: &Arc<Mutex<VecDeque<PrivateEventExpectation>>>,
    observed: &ObservedExchangeView,
) -> bool {
    if requested_generation <= reconciled_generation {
        return true;
    }
    let Ok(expectations) = expectations.lock() else {
        return false;
    };
    let relevant = expectations
        .iter()
        .filter(|expectation| {
            expectation.generation > reconciled_generation
                && expectation.generation <= requested_generation
        })
        .collect::<Vec<_>>();
    let mut expected_generation = reconciled_generation.saturating_add(1);
    for (index, expectation) in relevant.iter().enumerate() {
        if expectation.generation != expected_generation {
            return false;
        }
        let superseded_position = matches!(expectation.evidence, ExpectedPrivateEvent::Position(_))
            && relevant[index.saturating_add(1)..]
                .iter()
                .any(|later| matches!(later.evidence, ExpectedPrivateEvent::Position(_)));
        if !superseded_position && !observed.reflects(expectation) {
            return false;
        }
        expected_generation = expected_generation.saturating_add(1);
    }
    expected_generation > requested_generation
}

fn private_frame_max_age_ms(private_freshness_ms: u64) -> u64 {
    private_freshness_ms.saturating_mul(3).max(15_000)
}

fn source_freshness_ms(profile: &BotProfile, source_id: &str) -> u64 {
    match source_id {
        "kalshi-active-market" => profile.freshness.market_ms,
        "kalshi-private-account" => profile.freshness.private_ms,
        "coinbase-spot" | "kraken-spot" | "binance-derivative" => profile.freshness.spot_ms,
        "settlement-reference-state" | "pyth-reference" => profile.freshness.reference_ms,
        "solana-mainnet-rpc" | "route-quotes" | "marked-flow" => profile.freshness.reference_ms,
        _ => profile
            .freshness
            .spot_ms
            .max(profile.freshness.reference_ms),
    }
}

fn local_deadline_ms(exchange_close_ms: i64) -> i64 {
    // Freeze the exchange wall-clock close into the process monotonic domain.
    // CausalMarketState::wall_time_ms remains wall time for persisted lifecycle
    // deadlines; close_time_ms is intentionally monotonic for elapsed-time math.
    let remaining = exchange_close_ms.saturating_sub(wall_clock_ms());
    i64::try_from(monotonic_ns() / 1_000_000)
        .unwrap_or(i64::MAX)
        .saturating_add(remaining.max(0))
}

fn local_instant_ms(exchange_time_ms: i64) -> i64 {
    i64::try_from(monotonic_ns() / 1_000_000)
        .unwrap_or(i64::MAX)
        .saturating_add(exchange_time_ms.saturating_sub(wall_clock_ms()))
}

fn run_async<F>(future: F) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("runtime construction")
                        .block_on(future)
                })
                .join()
                .expect("run_async worker panicked")
        }),
        Err(_) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime construction")
            .block_on(future),
    }
}
pub(crate) fn monotonic_ns() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    ORIGIN
        .get_or_init(Instant::now)
        .elapsed()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}
fn record_latency_sample(samples: &mut VecDeque<u64>, value: u64) {
    if samples.len() >= 128 {
        samples.pop_front();
    }
    samples.push_back(value);
}
fn latency_p99_us(samples: &VecDeque<u64>) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let mut ordered: Vec<_> = samples.iter().copied().collect();
    ordered.sort_unstable();
    let index = (ordered.len().saturating_sub(1) * 99) / 100;
    ordered[index]
}
fn wall_clock_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}
fn anchored_wall_ms(origin_wall_ms: i64, elapsed: Duration) -> i64 {
    origin_wall_ms.saturating_add(i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
}
fn lifecycle_clock_ms() -> i64 {
    static ORIGIN: OnceLock<(Instant, i64)> = OnceLock::new();
    let (origin_instant, origin_wall_ms) = ORIGIN.get_or_init(|| (Instant::now(), wall_clock_ms()));
    // Keep an absolute value for restart persistence, but advance it only from
    // elapsed monotonic time so an NTP adjustment cannot stretch or collapse
    // a live CatchUp horizon.
    anchored_wall_ms(*origin_wall_ms, origin_instant.elapsed())
}
fn session_writer_lease_path(bot_root: &Path, simulation: bool) -> PathBuf {
    if simulation {
        return bot_root.join("runtime/simulation-writer.lock");
    }
    let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR").map_or_else(
        || {
            let uid = std::fs::metadata("/proc/self").map_or(0, |metadata| metadata.uid());
            PathBuf::from(format!("/run/user/{uid}"))
        },
        PathBuf::from,
    );
    runtime_dir.join("kalshi-crypto-bot.writer.lock")
}

fn source_ready(snapshot: &SourceSnapshot) -> bool {
    snapshot.status == SourceStatus::Ready && !matches!(snapshot.value, SourceValue::Heartbeat)
}

#[cfg(test)]
mod tests {
    use super::{
        ExpectedPrivateEvent, ObservedExchangeView, PrivateEventExpectation, RestGateway, Session,
        anchored_wall_ms, close_boundary_requires_evaluation, coinbase_rest_fallback_due,
        coinbase_rest_response_is_current, decode_jupiter_route, defer_private_warming_flat,
        discard_unattributed_contract_local_events, effective_order_time_in_force,
        fake_market_definition, fetch_exchange_view_async, is_coinbase_heartbeat,
        is_kraken_heartbeat, latency_p99_us, local_deadline_ms, mandatory_public_sources_ready,
        market_discovery_poll_delay, market_response_is_terminal, monotonic_ns,
        next_coinbase_version, official_reference_snapshot, private_events_are_reflected,
        private_reconciliation_is_ready, publish_kalshi_book_status, publish_private_event,
        record_latency_sample, reference_index_for_asset, refresh_kalshi_book_on_heartbeat,
        reset_market_interval_sources, run_async, selected_rate_limited_retry,
        selected_transition_requires_defer, session_writer_lease_path,
        settle_terminal_exchange_view, solana_native_snapshots, stale_entry_requires_cancel,
        wall_clock_ms, websocket_spot_symbols, write_operational_log,
    };
    use bot_domain::{
        Ambiguity, Asset, CausalMarketState, EntryTimeInForce as CandidateEntryTimeInForce,
        Environment, LifecycleCandidate, LifecycleExitBasis, LifecycleKind, MoneyMicros,
        OrderAction, OrderStatus, Outcome, OwnedLifecycle, OwnedOrder, PriceMicros,
        QuantityCenticontracts, SourceFamily, SourceSnapshot, SourceStatus, SourceValue,
        TargetDecision, TargetSide,
    };
    use execution_owner::{CreateRequest, ExchangeView, Gateway, MutationResult};
    use kalshi_runtime::{
        BookReconciler, EnvironmentEndpoints, ExchangePosition, KalshiRestClient, OrderTimeInForce,
    };
    use market_data::SourceSupervisor;
    use serde_json::json;
    use std::collections::{BTreeSet, VecDeque};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    #[test]
    fn local_latency_window_is_bounded_and_reports_its_observed_p99() {
        let mut samples = VecDeque::with_capacity(128);
        for value in 1..=200 {
            record_latency_sample(&mut samples, value);
        }

        assert_eq!(samples.len(), 128);
        assert_eq!(samples.front(), Some(&73));
        assert_eq!(samples.back(), Some(&200));
        assert_eq!(latency_p99_us(&samples), 198);
    }

    #[test]
    fn private_only_warming_flat_preserves_an_owned_residual_without_masking_other_flats() {
        assert!(defer_private_warming_flat(TargetSide::Flat, true, true));
        assert!(!defer_private_warming_flat(TargetSide::Flat, true, false));
        assert!(!defer_private_warming_flat(TargetSide::Flat, false, true));
        assert!(!defer_private_warming_flat(TargetSide::Yes, true, true));
    }

    #[test]
    fn stale_causal_input_cancels_only_an_unfilled_entry_not_an_owned_position() {
        assert!(stale_entry_requires_cancel(
            true,
            TargetSide::Yes,
            true,
            false
        ));
        assert!(!stale_entry_requires_cancel(
            true,
            TargetSide::Yes,
            false,
            false
        ));
        assert!(!stale_entry_requires_cancel(
            true,
            TargetSide::Flat,
            true,
            false
        ));
        assert!(!stale_entry_requires_cancel(
            false,
            TargetSide::Yes,
            true,
            false
        ));
        assert!(!stale_entry_requires_cancel(
            true,
            TargetSide::Yes,
            true,
            true
        ));
    }

    #[test]
    fn selected_three_successor_boundary_discards_only_unattributed_contract_events() {
        let snapshot = |source_id: &str, family: SourceFamily, value: SourceValue| SourceSnapshot {
            source_id: source_id.to_owned(),
            asset: Asset::Btc,
            family,
            source_time_ms: None,
            received_at_ns: 1,
            version: 1,
            status: SourceStatus::Ready,
            value,
        };
        let mut events = vec![
            snapshot(
                "kalshi-active-book-reset",
                SourceFamily::Kalshi,
                SourceValue::KalshiBookReset,
            ),
            snapshot(
                "btc-mesh/coinbase-btcusd/ws-00",
                SourceFamily::Spot,
                SourceValue::Spot {
                    price: 100_000.0,
                    bid: Some(99_999.0),
                    ask: Some(100_001.0),
                    signed_flow: 0.0,
                },
            ),
        ];

        discard_unattributed_contract_local_events(&mut events);

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source_id, "btc-mesh/coinbase-btcusd/ws-00");
    }

    #[test]
    fn discovery_polling_accelerates_only_near_the_exchange_boundary() {
        let definition = fake_market_definition(Asset::Btc);
        assert_eq!(
            market_discovery_poll_delay(Some(&definition), definition.close_time_ms - 20_000),
            Duration::from_secs(5),
        );
        assert_eq!(
            market_discovery_poll_delay(Some(&definition), definition.close_time_ms - 5_000),
            Duration::from_secs(1),
        );
        assert_eq!(
            market_discovery_poll_delay(Some(&definition), definition.close_time_ms - 200),
            Duration::from_millis(200),
        );
        assert_eq!(
            market_discovery_poll_delay(Some(&definition), definition.close_time_ms + 1),
            Duration::from_millis(100),
        );
    }

    #[test]
    fn selected_structural_action_is_released_until_the_owner_observes_a_submission() {
        let transition = strategies::executable_leg::LegTransition {
            asset: Asset::Btc,
            contract_generation: 1,
            causal_cut_ns: 10,
            book_version: 2,
            leg_id: 3,
            transition_id: 4,
            prior_phase: strategies::executable_leg::LegPhase::Quiet,
            phase: strategies::executable_leg::LegPhase::Ignition,
            action: strategies::executable_leg::LegAction::Enter,
            side: Some(Outcome::Yes),
            entry_basis: bot_domain::StructuralEntryBasis::KalshiLocal,
            urgency: 1.0,
            book: None,
            metrics: strategies::executable_leg::LegMetrics::default(),
            causes: vec!["strategy_transition:test_entry".to_owned()],
        };

        assert!(selected_transition_requires_defer(
            &transition,
            false,
            false
        ));
        assert!(!selected_transition_requires_defer(
            &transition,
            true,
            false
        ));
        assert!(!selected_transition_requires_defer(
            &transition,
            false,
            true
        ));
        let mut exit = transition.clone();
        exit.action = strategies::executable_leg::LegAction::Exit;
        exit.phase = strategies::executable_leg::LegPhase::Exhaustion;
        assert!(selected_transition_requires_defer(&exit, false, false));
        assert!(!selected_transition_requires_defer(&exit, true, false));
        assert!(!selected_transition_requires_defer(&exit, false, true));
        let (delay, retry) =
            selected_rate_limited_retry(&exit, false, Some(250)).expect("measured retry");
        assert_eq!(delay, Duration::from_millis(250));
        assert_eq!(retry, exit);
        assert!(selected_rate_limited_retry(&exit, true, Some(250)).is_none());
        let mut hold = transition;
        hold.action = strategies::executable_leg::LegAction::Hold;
        assert!(!selected_transition_requires_defer(&hold, false, false));
        assert!(selected_rate_limited_retry(&hold, false, Some(250)).is_none());
    }

    #[test]
    fn selected_owned_residual_enters_close_protection_after_a_preservation_flat_once() {
        assert!(close_boundary_requires_evaluation(
            true,
            false,
            true,
            TargetSide::Flat,
            true,
        ));
        assert!(!close_boundary_requires_evaluation(
            true,
            true,
            true,
            TargetSide::Flat,
            true,
        ));
        assert!(!close_boundary_requires_evaluation(
            true,
            false,
            true,
            TargetSide::Flat,
            false,
        ));
        assert!(close_boundary_requires_evaluation(
            true,
            false,
            false,
            TargetSide::Yes,
            false,
        ));
    }

    #[test]
    fn explicit_order_lifetime_reaches_both_acquisitions_and_reductions() {
        let mut request = create_request_fixture();
        request.time_in_force = OrderTimeInForce::ImmediateOrCancel;
        assert_eq!(
            effective_order_time_in_force(&request),
            OrderTimeInForce::ImmediateOrCancel
        );
        request.time_in_force = OrderTimeInForce::GoodTillCanceled;
        assert_eq!(
            effective_order_time_in_force(&request),
            OrderTimeInForce::GoodTillCanceled
        );
        request.action = OrderAction::Sell;
        request.time_in_force = OrderTimeInForce::ImmediateOrCancel;
        assert_eq!(
            effective_order_time_in_force(&request),
            OrderTimeInForce::ImmediateOrCancel
        );
    }

    #[test]
    fn exchange_wall_close_is_frozen_into_monotonic_deadline() {
        let before = i64::try_from(monotonic_ns() / 1_000_000).unwrap();
        let deadline = local_deadline_ms(wall_clock_ms().saturating_add(30_000));
        let after = i64::try_from(monotonic_ns() / 1_000_000).unwrap();
        assert!(deadline >= before.saturating_add(29_900));
        assert!(deadline <= after.saturating_add(30_100));
    }

    #[test]
    fn lifecycle_wall_deadline_advances_only_by_monotonic_elapsed_time() {
        let origin_wall_ms = 1_700_000_000_000_i64;
        assert_eq!(
            anchored_wall_ms(origin_wall_ms, Duration::from_millis(250)),
            origin_wall_ms + 250
        );
        assert_eq!(
            anchored_wall_ms(origin_wall_ms, Duration::from_secs(2)),
            origin_wall_ms + 2_000
        );
    }

    #[test]
    fn finalized_market_with_no_open_orders_reconciles_as_zero_mutable_exposure() {
        let response = json!({
            "market": {
                "ticker": "KXBTC15M-FINAL",
                "status": "finalized",
                "result": "no"
            }
        });
        assert!(market_response_is_terminal(&response, "KXBTC15M-FINAL"));
        assert!(!market_response_is_terminal(&response, "OTHER"));

        let mut view = ExchangeView {
            yes_position: QuantityCenticontracts::from_decimal("33.33").unwrap(),
            unowned_position_conflict: true,
            ..ExchangeView::default()
        };
        settle_terminal_exchange_view(&mut view);
        assert!(view.yes_position.is_zero());
        assert!(view.no_position.is_zero());
        assert!(!view.unowned_position_conflict);
    }

    #[test]
    fn simulation_snapshot_projects_rust_registry_mechanism_identity() {
        let root = std::env::temp_dir().join(format!(
            "suite-mechanism-projection-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-mechanism-test");
        let session = Session::bootstrap_simulation(&profile_path).unwrap();
        let snapshot = session.snapshot();
        let descriptor = strategies::mechanism_descriptor("btc-latency-rescue").unwrap();
        assert_eq!(snapshot.strategy_id, descriptor.strategy_id);
        assert_eq!(snapshot.mechanism_name, descriptor.name);
        assert_eq!(snapshot.mechanism_form, descriptor.form);
        assert_eq!(snapshot.mechanism_description, descriptor.description);
        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    fn write_btc_simulation_profile(root: &std::path::Path, stable_id: &str) -> std::path::PathBuf {
        std::fs::create_dir_all(root).unwrap();
        let profile_path = root.join("bot.toml");
        let profile = format!(
            r#"schema_version = 1
stable_id = "{stable_id}"
display_name = "BTC Acceptance Test"
bot_root = "{}"
asset = "BTC"
series_ticker = "KXBTC15M"
strategy_id = "btc-latency-rescue"
icon_path = "{}/icon.png"
environment = "production"
preferred_order_funds = "0.10"
credential_dir = "{}/secrets"
mandatory_sources = ["kalshi-active-market", "kalshi-private-account"]
optional_sources = ["settlement-reference-state", "coinbase-spot", "kraken-spot"]

[freshness]
market_ms = 3000
private_ms = 5000
spot_ms = 3000
reference_ms = 5000

[horizons]
fast_ms = 0
slow_ms = 0
entry_stop_before_close_ms = 0
stale_decision_ms = 0

[logging]
max_bytes = 1048576
retained_rotations = 2
"#,
            root.display(),
            root.display(),
            root.display()
        );
        std::fs::write(&profile_path, profile).unwrap();
        profile_path
    }

    #[test]
    fn operational_log_rotation_is_bounded() {
        let path = std::env::temp_dir().join(format!(
            "suite-log-test-{}-{}.log",
            std::process::id(),
            monotonic_ns()
        ));
        let (sender, receiver) = mpsc::sync_channel(4);
        let writer_path = path.clone();
        let writer = std::thread::spawn(move || {
            write_operational_log(&receiver, &writer_path, 32, 2);
        });
        sender.send("first operational event".to_owned()).unwrap();
        sender.send("second operational event".to_owned()).unwrap();
        drop(sender);
        writer.join().unwrap();
        assert!(path.exists());
        let rotated =
            path.with_file_name(format!("{}.1", path.file_name().unwrap().to_string_lossy()));
        assert!(rotated.exists());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(rotated);
        let _ = std::fs::remove_file(
            path.with_file_name(format!("{}.2", path.file_name().unwrap().to_string_lossy())),
        );
    }

    #[test]
    fn run_async_is_safe_inside_a_current_thread_runtime() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let value = runtime.block_on(async { run_async(async { 7_u8 }) });
        assert_eq!(value, 7);
    }

    #[test]
    fn websocket_symbols_match_current_coinbase_and_kraken_v2_products() {
        assert_eq!(websocket_spot_symbols(Asset::Btc), ("BTC-USD", "BTC/USD"));
        assert_eq!(
            websocket_spot_symbols(Asset::Doge),
            ("DOGE-USD", "DOGE/USD")
        );
        assert_eq!(websocket_spot_symbols(Asset::Sol), ("SOL-USD", "SOL/USD"));
    }

    #[test]
    fn coinbase_rest_fallback_policy_is_silent_bounded_and_version_owned() {
        assert!(!coinbase_rest_fallback_due(1_999, 1_000, 1_000));
        assert!(coinbase_rest_fallback_due(2_000, 1_000, 1_000));
        assert!(coinbase_rest_response_is_current(2_000, 2_000));
        assert!(!coinbase_rest_response_is_current(2_000, 2_001));

        let version = AtomicU64::new(0);
        assert_eq!(next_coinbase_version(&version), 1);
        assert_eq!(next_coinbase_version(&version), 2);
    }

    #[test]
    fn provider_heartbeats_are_recognized_without_treating_updates_as_heartbeats() {
        assert!(is_coinbase_heartbeat(r#"{"type":"heartbeat"}"#));
        assert!(is_coinbase_heartbeat(r#"{"channel":"heartbeats"}"#));
        assert!(!is_coinbase_heartbeat(r#"{"type":"ticker","price":"100"}"#));
        assert!(is_kraken_heartbeat(r#"{"channel":"heartbeat"}"#));
        assert!(!is_kraken_heartbeat(
            r#"{"channel":"trade","type":"update"}"#
        ));
    }

    #[test]
    fn rollover_purge_prevents_old_book_and_reference_reinjection() {
        let supervisor = Arc::new(Mutex::new(SourceSupervisor::default()));
        let mut market = CausalMarketState::empty(Asset::Btc, 1);
        let mut book = bot_domain::ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal("0.40").unwrap(),
            QuantityCenticontracts::from_decimal("1.00").unwrap(),
        )
        .unwrap();
        let snapshots = [
            SourceSnapshot {
                source_id: "kalshi-active-market".to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::Kalshi,
                source_time_ms: None,
                received_at_ns: 1,
                version: 1,
                status: SourceStatus::Ready,
                value: SourceValue::KalshiBook { book },
            },
            SourceSnapshot {
                source_id: "settlement-reference-state".to_owned(),
                asset: Asset::Btc,
                family: SourceFamily::OfficialReference,
                source_time_ms: None,
                received_at_ns: 1,
                version: 1,
                status: SourceStatus::Ready,
                value: SourceValue::Reference {
                    value: 100.0,
                    official: true,
                    window_average: Some(100.0),
                    window_count: Some(10),
                },
            },
        ];
        for snapshot in snapshots {
            market.publish(snapshot.clone());
            supervisor.lock().unwrap().publish(snapshot);
        }
        reset_market_interval_sources(&mut market, &supervisor);
        assert!(market.kalshi_book.best_wire_bid(Outcome::Yes).is_none());
        assert_eq!(market.reference_value, None);
        assert!(!market.sources.contains_key("kalshi-active-market"));
        assert!(!market.sources.contains_key("settlement-reference-state"));
        assert!(
            !market
                .source_publication_ns
                .contains_key("kalshi-active-market")
        );
        assert!(
            !market
                .source_publication_ns
                .contains_key("settlement-reference-state")
        );
        let retained = supervisor.lock().unwrap().latest();
        assert!(!retained.contains_key("kalshi-active-market"));
        assert!(!retained.contains_key("settlement-reference-state"));
    }

    #[test]
    fn rollover_waits_for_a_positive_strike_and_refreshes_same_ticker_rules() {
        let root = std::env::temp_dir().join(format!(
            "suite-rollover-rules-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-rollover-test");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let original_ticker = session.market.active_ticker.clone();
        session.market.close_time_ms = Some(0);

        let mut successor = fake_market_definition(Asset::Btc);
        successor.ticker = "KXBTC15M-NEXT".to_owned();
        successor.open_time_ms = wall_clock_ms().saturating_sub(1_000);
        successor.strike = Some(0.0);
        session.market_definition.publish(successor.clone());
        session.maybe_rollover(monotonic_ns());
        assert_eq!(session.market.active_ticker, original_ticker);

        successor.strike = Some(101_234.56);
        session.market_definition.publish(successor.clone());
        session.maybe_rollover(monotonic_ns());
        assert_eq!(
            session.market.active_ticker.as_deref(),
            Some("KXBTC15M-NEXT")
        );
        assert_eq!(session.market.strike, Some(101_234.56));

        successor.strike = Some(101_250.12);
        successor.settlement_decimals = 3;
        session.market_definition.publish(successor);
        session.maybe_rollover(monotonic_ns());
        assert_eq!(session.market.strike, Some(101_250.12));
        assert_eq!(session.market.settlement_decimals, 3);

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    fn run_ingress_acceptance(
        duration: Duration,
        minimum_updates: u64,
        minimum_ui_reads: u64,
        minimum_lag_samples: u64,
    ) {
        let root = std::env::temp_dir().join(format!(
            "suite-sustained-load-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-sustained-load");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        session.market.close_time_ms = Some(
            Session::now_ms()
                .saturating_add(i64::try_from(Duration::from_mins(30).as_millis()).unwrap()),
        );
        let supervisor = session.source_supervisor.clone();
        let supporting_snapshots: Vec<_> = supervisor
            .lock()
            .unwrap()
            .latest()
            .into_values()
            .filter(|snapshot| {
                snapshot.source_id != "coinbase-spot"
                    && snapshot.source_id != "kalshi-private-account"
                    && !matches!(snapshot.value, SourceValue::Heartbeat)
            })
            .collect();
        let updates = Arc::new(AtomicU64::new(0));
        let update_counter = updates.clone();
        let last_publish_at_ns = Arc::new(AtomicU64::new(0));
        let publish_clock = last_publish_at_ns.clone();
        let ingress_thread = std::thread::spawn(move || {
            let started = Instant::now();
            let interval = Duration::from_micros(1_750);
            let mut next = Instant::now();
            let mut version = 2_u64;
            while started.elapsed() < duration {
                let price = 100_000.0 + ((version % 200) as f64 - 100.0) * 0.01;
                let payload = format!(
                    r#"{{"type":"ticker","price":"{price:.2}","best_bid":"{:.2}","best_ask":"{:.2}","side":"sell","last_size":"0.01"}}"#,
                    price - 0.01,
                    price + 0.01
                );
                let received_at_ns = monotonic_ns();
                let snapshot =
                    market_data::coinbase::decode(&payload, Asset::Btc, received_at_ns, version)
                        .expect("synthetic Coinbase payload must decode");
                let mut locked = supervisor.lock().unwrap();
                locked.publish(snapshot);
                if version.is_multiple_of(50) {
                    for mut supporting in supporting_snapshots.clone() {
                        supporting.received_at_ns = received_at_ns;
                        supporting.source_time_ms = Some(wall_clock_ms());
                        supporting.version = version;
                        locked.publish(supporting);
                    }
                }
                drop(locked);
                update_counter.fetch_add(1, Ordering::Relaxed);
                publish_clock.store(received_at_ns, Ordering::Release);
                version = version.saturating_add(1);
                next += interval;
                if let Some(remaining) = next.checked_duration_since(Instant::now()) {
                    std::thread::sleep(remaining);
                } else {
                    next = Instant::now();
                }
            }
        });

        let started = Instant::now();
        let mut ui_reads = 0_u64;
        let mut lag_samples = 0_u64;
        let mut max_decision_age_ms = 0_u64;
        let mut max_ingress_version_lag = 0_u64;
        let mut next_ui = Instant::now();
        while started.elapsed() < duration {
            session.poll();
            if Instant::now() >= next_ui {
                let snapshot = session.snapshot();
                assert!(snapshot.latest_events.len() <= 200);
                let publish_age_ms = monotonic_ns()
                    .saturating_sub(last_publish_at_ns.load(Ordering::Acquire))
                    / 1_000_000;
                if started.elapsed() >= Duration::from_secs(1) && publish_age_ms <= 100 {
                    let decision_age_ms = snapshot
                        .last_decision_age_ms
                        .expect("active ingress must have a causal decision");
                    let published = updates.load(Ordering::Acquire);
                    let consumed = snapshot
                        .source_versions
                        .get("coinbase-spot")
                        .copied()
                        .unwrap_or_default()
                        .saturating_sub(1);
                    let version_lag = published.saturating_sub(consumed);
                    max_decision_age_ms = max_decision_age_ms.max(decision_age_ms);
                    max_ingress_version_lag = max_ingress_version_lag.max(version_lag);
                    lag_samples = lag_samples.saturating_add(1);
                    assert!(
                        decision_age_ms <= 250,
                        "decision lagged active ingress by {decision_age_ms}ms"
                    );
                    assert!(
                        version_lag <= 150,
                        "evaluator trailed the latest-slot ingress by {version_lag} versions"
                    );
                }
                ui_reads = ui_reads.saturating_add(1);
                next_ui += Duration::from_millis(100);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        ingress_thread.join().unwrap();
        let snapshot = session.snapshot();
        let update_count = updates.load(Ordering::Relaxed);
        println!(
            "updates={update_count} ui_reads={ui_reads} lag_samples={lag_samples} p99_us={} max_decision_age_ms={max_decision_age_ms} max_ingress_version_lag={max_ingress_version_lag}",
            snapshot.evaluator_p99_us,
        );
        assert!(
            update_count >= minimum_updates,
            "published only {update_count} updates"
        );
        assert!(
            ui_reads >= minimum_ui_reads,
            "completed only {ui_reads} UI reads"
        );
        assert!(
            lag_samples >= minimum_lag_samples,
            "completed only {lag_samples} active-ingress lag samples"
        );
        assert!(snapshot.source_ready);
        assert!(snapshot.evaluator_p99_us < 50_000);
        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    #[ignore = "30-second truthful ingress acceptance probe"]
    fn short_30_second_ingress_keeps_typed_sources_and_evaluator_current() {
        run_ingress_acceptance(Duration::from_secs(30), 15_000, 290, 280);
    }

    #[test]
    #[ignore = "15-minute sustained ingress acceptance probe"]
    fn sustained_500hz_ingress_keeps_evaluator_and_ui_current_for_fifteen_minutes() {
        run_ingress_acceptance(Duration::from_mins(15), 450_000, 8_900, 8_800);
    }

    #[test]
    fn production_rest_gateway_preserves_rate_limit_as_definitive_no_create() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, request_rx) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 8192];
            let length = stream.read(&mut request).unwrap();
            request_tx
                .send(String::from_utf8_lossy(&request[..length]).into_owned())
                .unwrap();
            let body = r#"{"error":"too many requests"}"#;
            write!(
                stream,
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let mut endpoints = EnvironmentEndpoints::for_environment(Environment::Demo).unwrap();
        endpoints.rest_base = format!("http://{address}/trade-api/v2").parse().unwrap();
        endpoints.websocket_base = "ws://127.0.0.1/ws".parse().unwrap();
        let client = KalshiRestClient::new(endpoints, None).unwrap();
        let mut gateway = RestGateway::new(client, false);
        let result = gateway.create(CreateRequest {
            client_order_id: "btc-test-client".to_owned(),
            ticker: "KXBTC15M-TEST".to_owned(),
            outcome: Outcome::Yes,
            action: OrderAction::Buy,
            price: PriceMicros::from_decimal("0.40").unwrap(),
            quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
            time_in_force: OrderTimeInForce::GoodTillCanceled,
            reduce_only: false,
        });
        server.join().unwrap();
        let request = request_rx.recv().unwrap();
        assert!(request.starts_with("POST /trade-api/v2/portfolio/events/orders "));
        assert_eq!(
            result,
            MutationResult::RateLimited {
                code: "too many requests".to_owned()
            }
        );
    }

    #[test]
    fn private_event_blocks_readiness_until_its_rest_generation_is_reconciled() {
        let sources = Arc::new(Mutex::new(SourceSupervisor::with_private_capacity(2)));
        let refresh = Arc::new(AtomicBool::new(false));
        let event_generation = Arc::new(AtomicU64::new(0));
        let expectations = Arc::new(Mutex::new(VecDeque::new()));
        publish_private_event(
            &sources,
            &refresh,
            &event_generation,
            &expectations,
            "fill",
            &json!({"fill_id":"fill-1"}),
        );
        assert!(refresh.load(Ordering::Acquire));
        assert_eq!(event_generation.load(Ordering::Acquire), 1);
        assert_eq!(
            expectations.lock().unwrap().front().cloned(),
            Some(PrivateEventExpectation {
                generation: 1,
                evidence: ExpectedPrivateEvent::Identity("fill-1".to_owned()),
            })
        );
        assert_eq!(sources.lock().unwrap().private_len(), 1);
        assert!(!private_reconciliation_is_ready(
            true, 1_000_000, 1_000_000, 100, 1, 0
        ));
        assert!(private_reconciliation_is_ready(
            true, 1_000_000, 1_000_000, 100, 1, 1
        ));
    }

    #[test]
    fn heartbeat_only_mandatory_source_and_missing_strike_fail_closed() {
        let root = std::env::temp_dir().join(format!(
            "suite-readiness-gates-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-readiness-gates");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let now_ns = session.market.now_ns;
        let source = session.market.sources.get_mut("coinbase-spot").unwrap();
        let typed_value = source.value.clone();
        source.value = SourceValue::Heartbeat;
        source.received_at_ns = now_ns;
        assert!(!mandatory_public_sources_ready(
            &session.market,
            &session.profile,
            now_ns
        ));
        assert!(session.set_enabled(true).is_err());

        session
            .market
            .sources
            .get_mut("coinbase-spot")
            .unwrap()
            .value = typed_value;
        session.market.strike = None;
        assert!(!session.snapshot().can_enable);
        assert!(session.set_enabled(true).is_err());
        session.market.strike = Some(100_000.0);
        session.private_event_generation.store(1, Ordering::Release);
        assert!(session.set_enabled(true).is_err());
        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn private_event_timeout_turns_trading_off_without_mutating_stale_inventory() {
        let root = std::env::temp_dir().join(format!(
            "suite-private-timeout-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-private-timeout");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let now_ns = monotonic_ns();
        session.owner.gateway.fake = false;
        session.owner.state.enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.private_connection.store(true, Ordering::Release);
        session
            .private_last_frame_at_ns
            .store(now_ns, Ordering::Release);
        session.private_event_generation.store(1, Ordering::Release);
        session
            .private_reconciled_generation
            .store(0, Ordering::Release);
        session.profile.freshness.private_ms = 0;
        session.private_event_pending_since_ns = Some(0);
        session.last_public_refresh_ns = 0;
        std::thread::sleep(Duration::from_millis(60));
        session.poll();
        assert!(!session.owner.state.enabled);
        assert_eq!(
            session.ui.fault.as_deref(),
            Some(super::PRIVATE_EVENT_RECONCILIATION_TIMED_OUT)
        );
        assert!(session.owner.state.owned_orders.is_empty());
        assert!(session.owner.state.position.is_flat());

        let recovered_at_ns = monotonic_ns();
        session.profile.freshness.private_ms = 5_000;
        session
            .private_last_frame_at_ns
            .store(recovered_at_ns, Ordering::Release);
        session
            .private_reconciled_at_ns
            .store(recovered_at_ns, Ordering::Release);
        session
            .private_reconciled_generation
            .store(1, Ordering::Release);
        std::thread::sleep(Duration::from_millis(60));
        session.poll();
        assert!(session.ui.fault.is_none());
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::ReadyOff
        );
        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn late_private_event_blocks_flat_mutation_until_its_generation_is_reconciled() {
        let root = std::env::temp_dir().join(format!(
            "suite-private-mutation-boundary-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-private-mutation-boundary");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        session.owner.state.enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.private_stream_ready = true;
        session.owner.state.position.yes = QuantityCenticontracts::from_decimal("1").unwrap();
        session.private_event_generation.store(1, Ordering::Release);
        session
            .private_reconciled_generation
            .store(0, Ordering::Release);
        let flat = bot_domain::TargetDecision::flat(
            1,
            MoneyMicros::from_decimal("0.10").unwrap(),
            "private contract is reconciling",
        );

        assert!(!session.apply_owner_decision_if_private_current(&flat).0);
        assert_eq!(session.owner.gateway.position.yes_position.raw(), 0);
        assert_eq!(session.owner.state.position.yes.raw(), 100);

        session
            .private_reconciled_generation
            .store(1, Ordering::Release);
        assert!(session.apply_owner_decision_if_private_current(&flat).0);
        assert!(session.owner.state.position.is_flat());

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn latest_private_position_supersedes_intermediate_partial_fill_positions() {
        let observed = ObservedExchangeView {
            exchange: ExchangeView::default(),
            owned_fill_basis: None,
            portfolio_value: MoneyMicros::ZERO,
            account_position: ExchangePosition {
                market_ticker: "K".to_owned(),
                yes: QuantityCenticontracts::from_decimal("0.83").unwrap(),
                no: QuantityCenticontracts::ZERO,
            },
            observed_event_ids: BTreeSet::new(),
            requested_generation: 4,
        };
        let expectations = Arc::new(Mutex::new(VecDeque::from([
            PrivateEventExpectation {
                generation: 3,
                evidence: ExpectedPrivateEvent::Position(
                    QuantityCenticontracts::from_decimal("0.50").unwrap(),
                ),
            },
            PrivateEventExpectation {
                generation: 4,
                evidence: ExpectedPrivateEvent::Position(
                    QuantityCenticontracts::from_decimal("0.83").unwrap(),
                ),
            },
        ])));

        assert!(private_events_are_reflected(4, 2, &expectations, &observed));
    }

    #[test]
    fn clean_closed_contract_private_transition_preserves_requested_on_for_successor() {
        let root = std::env::temp_dir().join(format!(
            "suite-private-rollover-transition-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-private-rollover-transition");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let now_ns = monotonic_ns();
        session.owner.gateway.fake = false;
        session.owner.state.enabled = true;
        session.requested_enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.market.close_time_ms = Some(Session::now_ms().saturating_sub(1));
        session.private_connection.store(false, Ordering::Release);
        session.private_reconcile_ok.store(true, Ordering::Release);
        session
            .private_reconciled_at_ns
            .store(now_ns, Ordering::Release);
        session.last_public_refresh_ns = 0;

        std::thread::sleep(Duration::from_millis(60));
        session.poll();

        assert!(!session.owner.state.enabled);
        assert!(session.requested_enabled);
        assert!(session.rollover_pending_enable);
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::Connecting
        );
        assert!(session.owner.state.position.is_flat());
        assert!(session.owner.state.owned_orders.is_empty());
        assert!(session.events.iter().any(|event| event.contains(
            "requested On state waits for successor private truth"
        )));

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn rollover_waits_for_an_open_successor_before_reusing_retained_authority() {
        let root = std::env::temp_dir().join(format!(
            "suite-successor-open-gate-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-successor-open-gate");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        session
            .owner
            .set_enabled(true, &session.writer_lease_path)
            .unwrap();
        session.owner.state.enabled = false;
        session.owner.state.runtime = bot_domain::RuntimeState::Connecting;
        session.requested_enabled = true;
        session.rollover_pending_enable = true;
        session.market.close_time_ms = Some(Session::now_ms().saturating_sub(1));
        let now_ns = session.market.now_ns;

        session.maybe_restore_rollover_authority(now_ns);
        assert!(!session.owner.state.enabled);
        assert!(session.requested_enabled);
        assert!(session.rollover_pending_enable);

        session.market.close_time_ms = Some(Session::now_ms().saturating_add(60_000));
        session.maybe_restore_rollover_authority(now_ns);
        assert!(session.owner.state.enabled);
        assert!(session.requested_enabled);
        assert!(!session.rollover_pending_enable);
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::TradingOn
        );

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn private_queue_overflow_preserves_owned_state_until_a_new_complete_rest_view() {
        let root = std::env::temp_dir().join(format!(
            "suite-private-overflow-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-private-overflow");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let held = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let now_ns = monotonic_ns();
        session.owner.gateway.fake = false;
        session.owner.state.enabled = true;
        session.requested_enabled = true;
        session.rollover_pending_enable = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.owner.state.position.yes = held;
        session.private_connection.store(true, Ordering::Release);
        session
            .private_last_frame_at_ns
            .store(now_ns, Ordering::Release);
        session.private_reconcile_ok.store(true, Ordering::Release);
        session
            .private_reconciled_at_ns
            .store(now_ns, Ordering::Release);

        for index in 0..257 {
            publish_private_event(
                &session.source_supervisor,
                &session.private_refresh_signal,
                &session.private_event_generation,
                &session.private_event_expectations,
                "fill",
                &json!({"fill_id": format!("overflow-fill-{index}")}),
            );
        }
        let overflow_generation = session.private_event_generation.load(Ordering::Acquire);
        std::thread::sleep(Duration::from_millis(60));
        session.poll();

        assert!(session.requested_enabled);
        assert!(session.rollover_pending_enable);
        assert!(session.owner.state.enabled);
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(
            session.private_overflow_generation,
            Some(overflow_generation)
        );
        assert!(!session.private_reconcile_ok.load(Ordering::Acquire));
        assert_eq!(
            session.ui.fault.as_deref(),
            Some(super::PRIVATE_EVENT_QUEUE_OVERFLOW)
        );

        let mut stale = session.account_view.read().unwrap();
        stale.exchange.yes_position = QuantityCenticontracts::ZERO;
        stale.exchange.last_fill = Some("stale-before-overflow".to_owned());
        stale.account_position.yes = QuantityCenticontracts::ZERO;
        stale.requested_generation = 0;
        session.account_view.publish(stale);
        std::thread::sleep(Duration::from_millis(60));
        session.poll();
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(
            session.private_overflow_generation,
            Some(overflow_generation)
        );
        assert!(!session.private_reconcile_ok.load(Ordering::Acquire));

        let mut incomplete = session.account_view.read().unwrap();
        incomplete.requested_generation = overflow_generation;
        incomplete.exchange.open_orders_complete = false;
        session.account_view.publish(incomplete);
        std::thread::sleep(Duration::from_millis(60));
        session.poll();
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(
            session.private_overflow_generation,
            Some(overflow_generation)
        );
        assert!(!session.private_reconcile_ok.load(Ordering::Acquire));

        let mut authoritative = session.account_view.read().unwrap();
        authoritative.exchange.yes_position = held;
        authoritative.exchange.last_fill = None;
        authoritative.exchange.open_orders_complete = true;
        authoritative.account_position.yes = held;
        authoritative.requested_generation = overflow_generation;
        session.account_view.publish(authoritative);
        std::thread::sleep(Duration::from_millis(60));
        session.poll();

        assert_eq!(session.private_overflow_generation, None);
        assert!(session.private_reconcile_ok.load(Ordering::Acquire));
        assert_eq!(session.owner.state.position.yes, held);
        assert!(session.owner.state.enabled);
        assert!(session.requested_enabled);
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::TradingOn
        );
        assert!(
            session
                .private_event_expectations
                .lock()
                .unwrap()
                .is_empty()
        );

        session.owner.gateway.position.yes_position = held;
        session.owner.gateway.fake = true;
        session.owner.cleanup(&session.writer_lease_path).unwrap();
        assert!(session.owner.state.position.is_flat());
        assert!(!session.owner.state.enabled);
        assert!(!session.requested_enabled);

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn off_and_shutdown_latch_supervisor_overflow_before_cleanup() {
        let root = std::env::temp_dir().join(format!(
            "suite-private-overflow-command-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-private-overflow-command");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let held = QuantityCenticontracts::from_decimal("0.50").unwrap();
        session.source_supervisor =
            Arc::new(Mutex::new(SourceSupervisor::with_private_capacity(1)));
        session.owner.gateway.fake = false;
        session.owner.state.position.yes = held;
        session.owner.state.enabled = true;
        session.requested_enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;

        for index in 0..2 {
            publish_private_event(
                &session.source_supervisor,
                &session.private_refresh_signal,
                &session.private_event_generation,
                &session.private_event_expectations,
                "fill",
                &json!({"fill_id": format!("command-overflow-{index}")}),
            );
        }

        session.set_enabled(false).unwrap();
        assert_eq!(session.private_overflow_generation, Some(2));
        assert_eq!(session.owner.state.position.yes, held);
        assert!(!session.owner.state.enabled);
        assert!(!session.requested_enabled);

        let shutdown = session.shutdown();
        assert!(shutdown.is_err());
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(session.private_overflow_generation, Some(2));

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn invalidated_websocket_book_is_published_as_stale_and_empty() {
        let sources = Arc::new(Mutex::new(SourceSupervisor::default()));
        let mut book = BookReconciler::default();
        book.book
            .set_bid(
                Outcome::Yes,
                PriceMicros::from_decimal("0.40").unwrap(),
                QuantityCenticontracts::from_decimal("1.00").unwrap(),
            )
            .unwrap();
        book.restore_after_gap();
        publish_kalshi_book_status(&sources, Asset::Btc, &book, 2, SourceStatus::Stale);
        let snapshot = sources.lock().unwrap().latest()["kalshi-active-market"].clone();
        assert_eq!(snapshot.status, SourceStatus::Stale);
        let SourceValue::KalshiBook { book } = snapshot.value else {
            panic!("book source must retain its typed payload");
        };
        assert!(book.best_wire_bid(Outcome::Yes).is_none());
        assert!(book.best_wire_ask(Outcome::Yes).is_none());
    }

    #[test]
    fn live_kalshi_heartbeat_refreshes_only_the_source_envelope() {
        let sources = Arc::new(Mutex::new(SourceSupervisor::default()));
        let mut book = BookReconciler::default();
        book.book
            .set_bid(
                Outcome::Yes,
                PriceMicros::from_decimal("0.40").unwrap(),
                QuantityCenticontracts::from_decimal("1.00").unwrap(),
            )
            .unwrap();
        book.book
            .set_bid(
                Outcome::No,
                PriceMicros::from_decimal("0.60").unwrap(),
                QuantityCenticontracts::from_decimal("1.00").unwrap(),
            )
            .unwrap();
        book.valid = true;
        let embedded_version = book.book.version;
        let mut envelope_version = 7;

        assert!(refresh_kalshi_book_on_heartbeat(
            &sources,
            Asset::Btc,
            &book,
            &mut envelope_version,
        ));
        assert_eq!(envelope_version, 8);
        let snapshot = sources.lock().unwrap().latest()["kalshi-active-market"].clone();
        assert_eq!(snapshot.version, 8);
        assert_eq!(snapshot.status, SourceStatus::Ready);
        let SourceValue::KalshiBook { book: refreshed } = snapshot.value else {
            panic!("heartbeat refresh must retain the typed book");
        };
        assert_eq!(refreshed.version, embedded_version);

        book.valid = false;
        assert!(!refresh_kalshi_book_on_heartbeat(
            &sources,
            Asset::Btc,
            &book,
            &mut envelope_version,
        ));
        assert_eq!(envelope_version, 8);
    }

    #[test]
    fn malformed_delta_forces_the_published_book_out_of_eligibility() {
        let sources = Arc::new(Mutex::new(SourceSupervisor::default()));
        let mut book = BookReconciler::default();
        book.book
            .set_bid(
                Outcome::Yes,
                PriceMicros::from_decimal("0.40").unwrap(),
                QuantityCenticontracts::from_decimal("1.00").unwrap(),
            )
            .unwrap();
        let malformed = json!({
            "market_ticker": "KXBTC15M-X",
            "seq": 2,
            "side": "yes",
            "price_dollars": "not-a-price",
            "delta_fp": "1.00"
        });
        assert!(kalshi_runtime::parse_delta(&malformed).is_err());
        let mut version = 1;
        super::invalidate_kalshi_book(&sources, Asset::Btc, &mut book, &mut version);
        let snapshot = sources.lock().unwrap().latest()["kalshi-active-market"].clone();
        assert_eq!(snapshot.status, SourceStatus::Stale);
        assert!(!book.valid);
        assert!(book.book.best_wire_bid(Outcome::Yes).is_none());
    }

    #[test]
    fn official_reference_fixture_preserves_index_time_and_final_window() {
        assert_eq!(reference_index_for_asset(Asset::Btc), "BRTI");
        assert_eq!(reference_index_for_asset(Asset::Doge), "DOGEUSD_RTI");
        assert_eq!(reference_index_for_asset(Asset::Sol), "SOLUSD_RTI");
        let payload = json!({
            "index_id": "BRTI",
            "received_at": 1_710_000_000_123_i64,
            "data": "{\"type\":\"value\",\"id\":\"BRTI\",\"time\":1710000000123,\"value\":\"68000.12\"}",
            "avg_60s_data": {"value": "68000.12000000", "window_size": 3},
            "last_60s_windowed_average_15min": {
                "value": "68000.23000000",
                "window_size": 14
            }
        });
        let snapshot = official_reference_snapshot(Asset::Btc, &payload, 99, 7).unwrap();
        assert_eq!(snapshot.source_time_ms, Some(1_710_000_000_123));
        let SourceValue::Reference {
            value,
            official,
            window_average,
            window_count,
        } = snapshot.value
        else {
            panic!("expected reference")
        };
        assert!((value - 68_000.12).abs() < f64::EPSILON);
        assert!(official);
        assert_eq!(window_average, Some(68_000.23));
        assert_eq!(window_count, Some(14));
    }

    #[test]
    fn official_reference_rejects_cross_asset_and_partial_accumulator_payloads() {
        let cross_asset = json!({
            "index_id": "SOLUSD_RTI",
            "value": "150.0",
            "ts_ms": 123
        });
        assert!(official_reference_snapshot(Asset::Btc, &cross_asset, 1, 1).is_none());
        let partial = json!({
            "index_id": "DOGEUSD_RTI",
            "value": "0.20",
            "ts_ms": 123,
            "last_60s_windowed_average_15min": {"value": "0.19"}
        });
        assert!(official_reference_snapshot(Asset::Doge, &partial, 1, 1).is_none());
    }

    #[test]
    fn simulation_writer_lease_is_isolated_from_production() {
        let simulation_root = std::env::temp_dir().join("suite-simulation-lease-test");
        let simulation = session_writer_lease_path(&simulation_root, true);
        let production = session_writer_lease_path(&simulation_root, false);
        assert!(simulation.starts_with(&simulation_root));
        assert_ne!(simulation, production);
        assert_eq!(
            simulation.file_name().and_then(|name| name.to_str()),
            Some("simulation-writer.lock")
        );
    }

    fn create_request_fixture() -> CreateRequest {
        CreateRequest {
            client_order_id: "btc-test-client".to_owned(),
            ticker: "KXBTC15M-TEST".to_owned(),
            outcome: Outcome::Yes,
            action: OrderAction::Buy,
            price: PriceMicros::from_decimal("0.40").unwrap(),
            quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
            time_in_force: OrderTimeInForce::GoodTillCanceled,
            reduce_only: false,
        }
    }

    fn owned_order_fixture(exchange_order_id: Option<&str>) -> OwnedOrder {
        OwnedOrder {
            bot_id: "btc-test".to_owned(),
            client_order_id: "btc-test-client".to_owned(),
            exchange_order_id: exchange_order_id.map(ToOwned::to_owned),
            market_ticker: "KXBTC15M-TEST".to_owned(),
            outcome: Outcome::Yes,
            action: OrderAction::Buy,
            price: PriceMicros::from_decimal("0.40").unwrap(),
            requested_quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
            filled_quantity: QuantityCenticontracts::ZERO,
            remaining_quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
            status: OrderStatus::Open,
            ambiguity: Ambiguity::None,
            intent_version: 1,
        }
    }

    #[test]
    fn row19_read_only_mode_denies_every_exchange_mutation_path() {
        let root = std::env::temp_dir().join(format!(
            "suite-row19-read-only-boundary-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row19-read-only");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        session.read_only = true;
        session.owner.gateway.mutations_allowed = false;

        let held = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let owned_order = owned_order_fixture(Some("row19-owned-order"));
        session.owner.state.position.yes = held;
        session.owner.state.owned_orders = vec![owned_order.clone()];
        session.owner.gateway.position.yes_position = held;

        assert!(session.set_enabled(true).is_err());
        assert!(!session.owner.state.enabled);

        let original_ticker = session.market.active_ticker.clone();
        let original_generation = session.contract_generation;
        session.market.close_time_ms = Some(0);
        let mut successor = fake_market_definition(Asset::Btc);
        successor.ticker = "KXBTC15M-ROW19-NEXT".to_owned();
        successor.open_time_ms = wall_clock_ms().saturating_sub(1_000);
        successor.strike = Some(101_234.56);
        session.market_definition.publish(successor);
        session.maybe_rollover(monotonic_ns());
        assert_eq!(session.market.active_ticker, original_ticker);
        assert_eq!(session.contract_generation, original_generation);
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(session.owner.state.owned_orders, vec![owned_order.clone()]);

        assert!(matches!(
            session.owner.gateway.create(create_request_fixture()),
            MutationResult::DefinitiveRejected { code }
                if code == "read_only_gateway_denied_create"
        ));
        assert!(matches!(
            session.owner.gateway.cancel(&owned_order),
            MutationResult::DefinitiveRejected { code }
                if code == "read_only_gateway_denied_cancel"
        ));
        assert_eq!(session.owner.gateway.position.yes_position, held);

        session.shutdown().unwrap();
        assert_eq!(session.owner.state.position.yes, held);
        assert_eq!(session.owner.state.owned_orders, vec![owned_order]);
        assert!(session.source_stop.load(Ordering::Acquire));

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn row19_execution_owner_fault_is_visible_and_forces_off() {
        let root = std::env::temp_dir().join(format!(
            "suite-row19-owner-fault-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row19-owner-fault");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        session.owner.state.enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.requested_enabled = true;
        session.rollover_pending_enable = true;

        let mut malformed = TargetDecision::flat(
            session.market.version,
            session.ui.preferred_funds,
            "row19 missing lifecycle probe",
        );
        malformed.version = 1;
        malformed.side = TargetSide::Yes;
        let _ = session.apply_owner_decision(&malformed);

        assert!(!session.owner.state.enabled);
        assert!(!session.requested_enabled);
        assert!(!session.rollover_pending_enable);
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::Faulted
        );
        assert!(session.ui.fault.as_deref().is_some_and(|detail| {
            detail.starts_with(super::EXECUTION_OWNER_FAULT_PREFIX)
                && detail.contains("no typed lifecycle candidate")
        }));

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn row19_read_only_snapshot_never_advertises_enable() {
        let root = std::env::temp_dir().join(format!(
            "suite-row19-read-only-projection-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row19-read-only-projection");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        assert!(session.exchange_mutations_allowed());

        session.read_only = true;
        session.owner.gateway.mutations_allowed = false;
        assert!(!session.exchange_mutations_allowed());
        assert!(!session.snapshot().can_enable);

        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn row19_cross_asset_strategy_profile_is_rejected() {
        let root = std::env::temp_dir().join(format!(
            "suite-row19-cross-asset-profile-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row19-cross-asset");
        let profile = std::fs::read_to_string(&profile_path)
            .unwrap()
            .replace("asset = \"BTC\"", "asset = \"DOGE\"")
            .replace(
                "series_ticker = \"KXBTC15M\"",
                "series_ticker = \"KXDOGE15M\"",
            );
        std::fs::write(&profile_path, profile).unwrap();

        let Err(error) = Session::bootstrap_simulation(&profile_path) else {
            panic!("cross-asset strategy profile was accepted");
        };
        assert!(error.to_string().contains(
            "production engine btc-latency-rescue is bound to BTC but profile btc-row19-cross-asset declares DOGE"
        ));

        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn row19_shutdown_cleanup_error_forces_safe_off() {
        let root = std::env::temp_dir().join(format!(
            "suite-row19-shutdown-safe-off-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row19-shutdown-safe-off");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let (gateway, server) = gateway_with_one_response(
            "500 Internal Server Error",
            r#"{"error":{"code":"row19_shutdown_probe"}}"#,
        );
        session.owner.gateway = gateway;
        session.owner.state.enabled = true;
        session.owner.state.runtime = bot_domain::RuntimeState::TradingOn;
        session.requested_enabled = true;
        session.rollover_pending_enable = true;

        assert!(session.shutdown().is_err());
        assert!(!session.owner.state.enabled);
        assert!(!session.requested_enabled);
        assert!(!session.rollover_pending_enable);
        assert_eq!(
            session.owner.state.runtime,
            bot_domain::RuntimeState::Faulted
        );
        assert!(session.ui.fault.as_deref().is_some_and(|detail| {
            detail.starts_with(super::EXECUTION_OWNER_FAULT_PREFIX)
                && detail.contains("shutdown cleanup failed")
        }));

        server.join().unwrap();
        drop(session);
        let _ = std::fs::remove_dir_all(root);
    }

    fn gateway_with_one_response(
        status: &str,
        body: &str,
    ) -> (RestGateway, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let status = status.to_owned();
        let body = body.to_owned();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 8192];
            let _ = stream.read(&mut request).unwrap();
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let mut endpoints = EnvironmentEndpoints::for_environment(Environment::Demo).unwrap();
        endpoints.rest_base = format!("http://{address}/trade-api/v2").parse().unwrap();
        endpoints.websocket_base = "ws://127.0.0.1/ws".parse().unwrap();
        let client = KalshiRestClient::new(endpoints, None).unwrap();
        (RestGateway::new(client, false), server)
    }

    fn gateway_with_dropped_connection() -> (RestGateway, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 8192];
            let _ = stream.read(&mut request).unwrap();
        });
        let mut endpoints = EnvironmentEndpoints::for_environment(Environment::Demo).unwrap();
        endpoints.rest_base = format!("http://{address}/trade-api/v2").parse().unwrap();
        endpoints.websocket_base = "ws://127.0.0.1/ws".parse().unwrap();
        let client = KalshiRestClient::new(endpoints, None).unwrap();
        (RestGateway::new(client, false), server)
    }

    fn account_client_with_orders(
        orders_body: &str,
    ) -> (Arc<KalshiRestClient>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let orders_body = orders_body.to_owned();
        let server = std::thread::spawn(move || {
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0_u8; 8192];
                let length = stream.read(&mut request).unwrap();
                let request = String::from_utf8_lossy(&request[..length]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap();
                let body = if path.starts_with("/trade-api/v2/portfolio/balance") {
                    r#"{"balance":10000,"portfolio_value":10025}"#
                } else if path.starts_with("/trade-api/v2/portfolio/orders") {
                    &orders_body
                } else if path.starts_with("/trade-api/v2/portfolio/fills") {
                    r#"{"fills":[{"fill_id":"fill-1","trade_id":"trade-1","order_id":"filled-order","client_order_id":"btc-test-0123456789-1234abcd-0000000002","ticker":"K","outcome_side":"yes","book_side":"bid","action":"buy","count_fp":"0.25","yes_price_dollars":"0.42","no_price_dollars":"0.58","fee_cost":"0.01","ts_ms":1}],"cursor":""}"#
                } else if path.starts_with("/trade-api/v2/portfolio/positions") {
                    r#"{"market_positions":[{"ticker":"K","position_fp":"0.25"}],"event_positions":[],"cursor":""}"#
                } else {
                    panic!("unexpected account request path {path}");
                };
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let mut endpoints = EnvironmentEndpoints::for_environment(Environment::Demo).unwrap();
        endpoints.rest_base = format!("http://{address}/trade-api/v2").parse().unwrap();
        endpoints.websocket_base = "ws://127.0.0.1/ws".parse().unwrap();
        let client = KalshiRestClient::new(endpoints, None).unwrap();
        (Arc::new(client), server)
    }

    #[test]
    fn production_account_transport_decodes_a_complete_owned_view() {
        let orders = r#"{"orders":[{"order_id":"open-order","client_order_id":"btc-test-0123456789-1234abcd-0000000001","ticker":"K","side":"yes","action":"buy","outcome_side":"yes","book_side":"bid","yes_price_dollars":"0.40","fill_count_fp":"0.00","remaining_count_fp":"1.00","status":"resting"}],"cursor":""}"#;
        let (client, server) = account_client_with_orders(orders);
        let view = run_async(fetch_exchange_view_async(
            client,
            "btc-test".to_owned(),
            "K".to_owned(),
            Vec::new(),
        ))
        .unwrap();
        server.join().unwrap();

        assert_eq!(
            view.exchange.yes_position,
            QuantityCenticontracts::from_decimal("0.25").unwrap()
        );
        assert_eq!(view.exchange.no_position, QuantityCenticontracts::ZERO);
        assert_eq!(view.exchange.owned_orders.len(), 1);
        assert_eq!(
            view.exchange.owned_orders[0].client_order_id,
            "btc-test-0123456789-1234abcd-0000000001"
        );
        assert!(view.exchange.open_orders_complete);
        assert!(!view.exchange.unowned_position_conflict);
        assert!(
            view.exchange
                .resolved_client_order_ids
                .iter()
                .any(|id| id == "btc-test-0123456789-1234abcd-0000000001")
        );
        assert!(
            view.exchange
                .resolved_client_order_ids
                .iter()
                .any(|id| id == "btc-test-0123456789-1234abcd-0000000002")
        );
        assert_eq!(view.portfolio_value.to_decimal(), "100.25");
        let reflected_fill = PrivateEventExpectation {
            generation: 3,
            evidence: ExpectedPrivateEvent::Identity("fill-1".to_owned()),
        };
        let expectations = Arc::new(Mutex::new(VecDeque::from([reflected_fill])));
        assert!(private_events_are_reflected(3, 2, &expectations, &view));
        let unseen_fill = PrivateEventExpectation {
            generation: 3,
            evidence: ExpectedPrivateEvent::Identity("fill-not-in-rest".to_owned()),
        };
        let latest_only_would_match = PrivateEventExpectation {
            generation: 4,
            evidence: ExpectedPrivateEvent::Identity("fill-1".to_owned()),
        };
        let burst = Arc::new(Mutex::new(VecDeque::from([
            unseen_fill,
            latest_only_would_match,
        ])));
        assert!(!private_events_are_reflected(4, 2, &burst, &view));
        let reflected_position = PrivateEventExpectation {
            generation: 4,
            evidence: ExpectedPrivateEvent::Position(
                QuantityCenticontracts::from_decimal("0.25").unwrap(),
            ),
        };
        let position = Arc::new(Mutex::new(VecDeque::from([reflected_position])));
        assert!(private_events_are_reflected(4, 3, &position, &view));
    }

    #[test]
    fn production_account_transport_refuses_malformed_open_order_completeness() {
        let orders = r#"{"orders":[{"order_id":"open-order","client_order_id":"btc-test-0123456789-1234abcd-0000000001","ticker":"K","outcome_side":"yes","fill_count_fp":"0.00","remaining_count_fp":"1.00","status":"resting"}],"cursor":""}"#;
        let (client, server) = account_client_with_orders(orders);
        let error = run_async(fetch_exchange_view_async(
            client,
            "btc-test".to_owned(),
            "K".to_owned(),
            Vec::new(),
        ))
        .unwrap_err();
        server.join().unwrap();
        assert!(error.contains("price"));
    }

    #[test]
    fn production_adapter_decodes_create_success_and_requires_order_identity() {
        let body = r#"{"order_id":"exchange-order","fill_count":"0.25","remaining_count":"0.75","ts_ms":1}"#;
        let (mut gateway, server) = gateway_with_one_response("201 Created", body);
        assert_eq!(
            gateway.create(create_request_fixture()),
            MutationResult::Accepted {
                exchange_order_id: Some("exchange-order".to_owned()),
                filled: QuantityCenticontracts::from_decimal("0.25").unwrap(),
                remaining: QuantityCenticontracts::from_decimal("0.75").unwrap(),
            }
        );
        server.join().unwrap();

        let body = r#"{"fill_count":"0.25","remaining_count":"0.75","ts_ms":1}"#;
        let (mut missing_identity, server) = gateway_with_one_response("201 Created", body);
        assert!(matches!(
            missing_identity.create(create_request_fixture()),
            MutationResult::Ambiguous { operation } if operation.contains("order_id")
        ));
        server.join().unwrap();

        let body = r#"{"order_id":"exchange-order","ts_ms":1}"#;
        let (mut missing_counts, server) = gateway_with_one_response("201 Created", body);
        assert!(matches!(
            missing_counts.create(create_request_fixture()),
            MutationResult::Ambiguous { operation } if operation.contains("fill_count")
        ));
        server.join().unwrap();
    }

    #[test]
    fn production_adapter_treats_connection_loss_after_send_as_ambiguous() {
        let (mut gateway, server) = gateway_with_dropped_connection();
        assert!(matches!(
            gateway.create(create_request_fixture()),
            MutationResult::Ambiguous { operation } if operation.contains("create")
        ));
        server.join().unwrap();
    }

    #[test]
    fn production_adapter_distinguishes_rejection_conflict_and_server_ambiguity() {
        let (mut rejected, server) =
            gateway_with_one_response("400 Bad Request", r#"{"error":{"code":"invalid_order"}}"#);
        assert_eq!(
            rejected.create(create_request_fixture()),
            MutationResult::DefinitiveRejected {
                code: "invalid_order".to_owned()
            }
        );
        server.join().unwrap();

        let (mut conflict, server) = gateway_with_one_response(
            "409 Conflict",
            r#"{"error":{"code":"duplicate_client_order_id"}}"#,
        );
        assert_eq!(
            conflict.create(create_request_fixture()),
            MutationResult::Conflict {
                code: "duplicate_client_order_id".to_owned()
            }
        );
        server.join().unwrap();

        let (mut server_error, server) = gateway_with_one_response(
            "500 Internal Server Error",
            r#"{"error":{"code":"internal"}}"#,
        );
        assert!(matches!(
            server_error.create(create_request_fixture()),
            MutationResult::Ambiguous { operation } if operation.contains("internal")
        ));
        server.join().unwrap();

        let (mut malformed, server) = gateway_with_one_response("200 OK", "not-json");
        assert!(matches!(
            malformed.create(create_request_fixture()),
            MutationResult::Ambiguous { operation } if operation.contains("JSON")
        ));
        server.join().unwrap();
    }

    #[test]
    fn production_cancel_404_requires_reconciliation_and_missing_id_is_definitive() {
        let (mut gateway, server) =
            gateway_with_one_response("404 Not Found", r#"{"error":{"code":"order_not_found"}}"#);
        assert_eq!(
            gateway.cancel(&owned_order_fixture(Some("exchange-order"))),
            MutationResult::Conflict {
                code: "order_not_found".to_owned()
            }
        );
        server.join().unwrap();

        let mut endpoints = EnvironmentEndpoints::for_environment(Environment::Demo).unwrap();
        endpoints.rest_base = "http://127.0.0.1:1/trade-api/v2".parse().unwrap();
        let client = KalshiRestClient::new(endpoints, None).unwrap();
        let mut gateway = RestGateway::new(client, false);
        assert_eq!(
            gateway.cancel(&owned_order_fixture(None)),
            MutationResult::DefinitiveRejected {
                code: "missing_exchange_order_id".to_owned()
            }
        );
    }

    #[test]
    fn row16_all_profiles_project_rust_owned_truth_and_every_native_control_is_consumed() {
        let bindings = strategies::production::bindings();
        assert_eq!(bindings.len(), 14);
        let mut strategy_ids = std::collections::BTreeSet::new();
        for binding in bindings {
            assert!(strategy_ids.insert(binding.engine_id));
            let descriptor = strategies::mechanism_descriptor(binding.engine_id)
                .expect("each production binding has one Rust UI descriptor");
            assert_eq!(descriptor.strategy_id, binding.engine_id);
            assert!(!descriptor.name.is_empty());
            assert!(!descriptor.form.is_empty());
            assert!(!descriptor.description.is_empty());
        }

        let root = std::env::temp_dir().join(format!(
            "suite-row16-ui-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-row16-ui");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        let simulation_root = session.profile.bot_root.clone();
        let now_ns = monotonic_ns().max(1_000_000_000);
        let market_clock_ms = 1_800_000_123_456_i64;
        session.market.now_ns = now_ns;
        session.market.wall_time_ms = market_clock_ms;
        session.market.close_time_ms = Some(Session::now_ms().saturating_add(60_000));
        session.market.strike = Some(101_234.5);
        session.market.sources.remove("settlement-reference-state");
        session.market.publish(SourceSnapshot {
            source_id: "settlement-reference-state".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::OfficialReference,
            source_time_ms: Some(market_clock_ms),
            received_at_ns: now_ns.saturating_sub(321_000_000),
            version: 77,
            status: SourceStatus::Ready,
            value: SourceValue::Reference {
                value: 101_250.25,
                official: true,
                window_average: Some(101_249.75),
                window_count: Some(42),
            },
        });
        session.market.reference_value = Some(101_250.25);
        session.market.reference_official = true;
        session.market.reference_window_average = Some(101_249.75);
        session.market.reference_window_count = Some(42);
        session.contract_generation = 7;
        session.rollover_pending_enable = true;

        let quantity = QuantityCenticontracts::from_decimal("1.25").unwrap();
        let entry_price = PriceMicros::from_decimal("0.42").unwrap();
        let exit_price = PriceMicros::from_decimal("0.57").unwrap();
        let mut candidate = LifecycleCandidate {
            candidate_id: "row16-owned-lifecycle".to_owned(),
            structural_identity: None,
            kind: LifecycleKind::CatchUp,
            exit_basis: LifecycleExitBasis::FutureExecutableBid,
            side: TargetSide::Yes,
            quantity,
            entry_time_in_force: CandidateEntryTimeInForce::GoodTillCanceled,
            entry_limit_price: entry_price,
            entry_average_price: entry_price,
            predicted_exit_top_price: exit_price,
            predicted_exit_average_price: exit_price,
            entry_notional: MoneyMicros::from_raw(52_500),
            predicted_exit_notional: MoneyMicros::from_raw(71_250),
            deadline_ms: Session::now_ms().saturating_add(30_000),
            entry_fee: MoneyMicros::from_raw(100),
            entry_balance_rounding_cost: MoneyMicros::from_raw(400),
            exit_fee: MoneyMicros::from_raw(100),
            exit_balance_rounding_cost: MoneyMicros::from_raw(250),
            uncertainty_cost: MoneyMicros::from_raw(1_000),
            economic_margin_cost: MoneyMicros::from_raw(1_000),
            expected_net: MoneyMicros::ZERO,
        };
        candidate.expected_net = candidate.computed_expected_net();
        session.decision = TargetDecision {
            version: 91,
            side: TargetSide::Yes,
            requested_funds: MoneyMicros::from_raw(100_000),
            requested_quantity: Some(quantity),
            preferred_price: Some(entry_price),
            exit_time_in_force: None,
            observed_liquidation_limit: None,
            observed_liquidation_proceeds: None,
            observed_liquidation_notional: None,
            strength: 0.75,
            gross_edge: 0.15,
            expected_net: candidate.expected_net,
            lifecycle: Some(candidate.clone()),
            horizon_ms: 500,
            reason: "row-16 Rust projection fixture".to_owned(),
            stale_after_ms: 1_000,
        };
        session.owner.state.position.yes = quantity;
        session.owner.state.position.no = QuantityCenticontracts::ZERO;
        session.owner.state.owned_lifecycle = Some(OwnedLifecycle::from(&candidate));
        session.owner.state.ambiguity = Ambiguity::CreateUnknown;

        let snapshot = session.snapshot();
        assert_eq!(snapshot.contract_generation, 7);
        assert_eq!(snapshot.market_clock_ms, market_clock_ms);
        assert_eq!(snapshot.causal_cut_ns, session.market.now_ns);
        assert_eq!(snapshot.strike, Some(101_234.5));
        assert_eq!(snapshot.reference_price, Some(101_250.25));
        assert_eq!(
            snapshot.mandatory_source_ages_ms["settlement-reference-state"],
            321
        );
        assert_eq!(snapshot.lifecycle_kind, Some(LifecycleKind::CatchUp));
        assert_eq!(snapshot.expected_net, candidate.expected_net);
        assert_eq!(snapshot.desired_side, TargetSide::Yes);
        assert_eq!(snapshot.yes_position, quantity);
        assert_eq!(snapshot.no_position, QuantityCenticontracts::ZERO);
        assert_eq!(snapshot.owned_lifecycle_kind, Some(LifecycleKind::CatchUp));
        assert_eq!(snapshot.owned_lifecycle_side, Some(TargetSide::Yes));
        assert_eq!(snapshot.owned_lifecycle_quantity, Some(quantity));
        assert_eq!(
            snapshot.owned_lifecycle_candidate_id.as_deref(),
            Some("row16-owned-lifecycle")
        );
        assert_eq!(snapshot.ownership_ambiguity, Ambiguity::CreateUnknown);
        assert!(snapshot.rollover_pending_enable);

        let contract = crate::commands::rust_ui_contract();
        assert_eq!(contract.schema_version, 2);
        assert_eq!(contract.controls.len(), 5);
        assert_eq!(contract.projections.len(), 13);
        let suite_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .unwrap();
        let index = std::fs::read_to_string(suite_root.join("ui/index.html")).unwrap();
        let application = std::fs::read_to_string(suite_root.join("ui/app.js")).unwrap();
        let native =
            std::fs::read_to_string(suite_root.join("crates/desktop-app/src/commands.rs")).unwrap();
        let mut semantics = std::collections::BTreeSet::new();
        for binding in contract.controls {
            assert!(semantics.insert(binding.semantic));
            assert!(index.contains(&format!("id=\"{}\"", binding.element_id)));
            assert!(application.contains(binding.semantic));
            assert!(native.contains(&format!("\"{}\" =>", binding.command)));
        }
        for binding in contract.projections {
            assert!(semantics.insert(binding.semantic));
            assert!(index.contains(&format!("id=\"{}\"", binding.element_id)));
            assert!(application.contains(binding.semantic));
        }
        assert!(application.contains("invoke('get_ui_contract')"));

        drop(session);
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(simulation_root);
    }

    #[test]
    fn solana_native_projection_emits_real_leader_and_fee_lanes() {
        let projection = json!({"projection": {
            "processed": 1_010,
            "confirmed": 1_008,
            "finalized": 1_000,
            "leader": "leader-public-key",
            "performance": {"numSlots": 150, "samplePeriodSecs": 60},
            "priority_fees": [
                {"slot": 1_009, "prioritizationFee": 100},
                {"slot": 1_008, "prioritizationFee": 300},
                {"slot": 1_007, "prioritizationFee": 200}
            ]
        }});
        let mut previous_fee = Some(100.0);
        let snapshots = solana_native_snapshots(&projection, 5_000, 7, &mut previous_fee);
        assert_eq!(snapshots.len(), 2);
        assert_eq!(snapshots[0].source_id, "solana-leader-state");
        assert_eq!(snapshots[1].source_id, "solana-fee-conflict-state");
        assert_eq!(previous_fee, Some(200.0));
        assert!(snapshots.iter().all(|snapshot| {
            snapshot.asset == Asset::Sol
                && snapshot.status == SourceStatus::Ready
                && matches!(snapshot.value, SourceValue::Flow { .. })
        }));
    }

    #[test]
    fn selected_three_d_bootstrap_is_silent_and_projection_has_no_archives() {
        let root = std::env::temp_dir().join(format!(
            "suite-selected-d-silence-{}-{}",
            std::process::id(),
            monotonic_ns()
        ));
        let profile_path = write_btc_simulation_profile(&root, "btc-latency-rescue");
        let mut session = Session::bootstrap_simulation(&profile_path).unwrap();
        assert!(session.is_selected_profile());
        assert!(session.log_tx.is_none());
        assert!(session.events.is_empty());
        session.record(["must not be formatted into a selected archive".to_owned()]);
        assert!(session.events.is_empty());
        let snapshot = session.snapshot();
        assert!(snapshot.latest_events.is_empty());
        assert!(snapshot.source_values.is_empty());
        let simulation_root = session.profile.bot_root.clone();
        assert!(!simulation_root.join("runtime/logs").exists());
        session
            .owner
            .finish_selected_shutdown(Duration::from_millis(250), &session.writer_lease_path);
        drop(session);
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(simulation_root);
    }

    #[test]
    fn jupiter_quote_decodes_as_an_observed_rate_capacity_and_defect() {
        let quote = json!({
            "outAmount": "15000000",
            "priceImpactPct": "0.001",
            "routePlan": [{"swapInfo": {"label": "Raydium CLMM"}}]
        });
        let (rate, capacity, defect) = decode_jupiter_route(&quote).expect("valid quote");
        assert_eq!(rate, 150.0);
        assert_eq!(capacity, 0.1);
        assert_eq!(defect, 0.001);
    }
}
