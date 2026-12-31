use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail, ensure};
use bot_domain::{Ambiguity, TargetSide, UiSnapshot};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::supervisor::{
    PRIVATE_EVENT_RECONCILING, PRIVATE_RECONCILIATION_UNAVAILABLE, PRIVATE_STREAM_RECONNECTING,
    Session,
};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const MONITOR_INTERVAL: Duration = Duration::from_millis(20);
const READY_TIMEOUT: Duration = Duration::from_mins(5);
// A cycle labeled "fresh" must become fully ready within the first thirty
// seconds of the fifteen-minute successor. A late discovery is skipped and the
// observer continues warming Off until the next boundary.
const FRESH_CONTRACT_MIN_REMAINING_MS: i64 = 870_000;
const OWNERSHIP_AMBIGUITY_GRACE: Duration = Duration::from_secs(5);
const DEGRADED_GRACE: Duration = Duration::from_secs(30);
const ROLLOVER_GRACE: Duration = Duration::from_secs(90);
const CLEANUP_TIMEOUT: Duration = Duration::from_mins(5);

#[derive(Debug, Default, Serialize)]
struct Metrics {
    observation_count: u64,
    decision_change_count: u64,
    flat_observations: u64,
    yes_observations: u64,
    no_observations: u64,
    nonflat_position_observations: u64,
    maximum_absolute_position_centicontracts: i64,
    maximum_evaluator_p99_us: u64,
    maximum_source_admission_p99_us: u64,
    maximum_source_admission_us: u64,
    maximum_poll_path_p99_us: u64,
    maximum_poll_path_us: u64,
    maximum_owner_apply_p99_us: u64,
    maximum_owner_apply_us: u64,
    maximum_gateway_mutation_p99_us: u64,
    maximum_gateway_mutation_us: u64,
    ordered_public_events_admitted: u64,
    maximum_ordered_public_queue_depth: u64,
    maximum_mandatory_source_age_ms: u64,
    rollover_count: u64,
    degraded_observations: u64,
    transport_degraded_observations: u64,
    fail_closed_market_observations: u64,
    starting_balance_micros: Option<i64>,
    ending_balance_micros: Option<i64>,
    minimum_balance_micros: Option<i64>,
    maximum_balance_micros: Option<i64>,
    starting_portfolio_value_micros: Option<i64>,
    ending_portfolio_value_micros: Option<i64>,
    minimum_portfolio_value_micros: Option<i64>,
    maximum_portfolio_value_micros: Option<i64>,
    tickers: BTreeSet<String>,
    contract_generations: BTreeSet<u64>,
    client_order_ids: BTreeSet<String>,
    exchange_order_ids: BTreeSet<String>,
    fill_ids: BTreeSet<String>,
    minimum_effective_allocation_micros: Option<i64>,
    maximum_effective_allocation_micros: Option<i64>,
    minimum_computed_quantity_centicontracts: Option<i64>,
    maximum_computed_quantity_centicontracts: Option<i64>,
    minimum_computed_notional_micros: Option<i64>,
    maximum_computed_notional_micros: Option<i64>,
    maximum_computed_fee_micros: Option<i64>,
    maximum_computed_debit_micros: Option<i64>,
    maximum_allocation_overage_micros: Option<i64>,
    venue_minimum_promotion_observations: u64,
    balance_constrained_sizing_observations: u64,
    capacity_constrained_sizing_observations: u64,
    event_counts: BTreeMap<String, u64>,
    #[serde(skip)]
    previous_decision_version: Option<u64>,
    #[serde(skip)]
    previous_rollover_pending: bool,
}

impl Metrics {
    fn observe(&mut self, snapshot: &UiSnapshot) {
        self.observation_count = self.observation_count.saturating_add(1);
        if self.previous_decision_version != Some(snapshot.decision_version) {
            self.decision_change_count = self.decision_change_count.saturating_add(1);
            self.previous_decision_version = Some(snapshot.decision_version);
        }
        match snapshot.desired_side {
            TargetSide::Flat => self.flat_observations = self.flat_observations.saturating_add(1),
            TargetSide::Yes => self.yes_observations = self.yes_observations.saturating_add(1),
            TargetSide::No => self.no_observations = self.no_observations.saturating_add(1),
        }
        let absolute_position = snapshot
            .yes_position
            .raw()
            .abs()
            .max(snapshot.no_position.raw().abs());
        if absolute_position > 0 {
            self.nonflat_position_observations =
                self.nonflat_position_observations.saturating_add(1);
        }
        self.maximum_absolute_position_centicontracts = self
            .maximum_absolute_position_centicontracts
            .max(absolute_position);
        self.maximum_evaluator_p99_us =
            self.maximum_evaluator_p99_us.max(snapshot.evaluator_p99_us);
        self.maximum_source_admission_p99_us = self
            .maximum_source_admission_p99_us
            .max(snapshot.source_admission_p99_us);
        self.maximum_source_admission_us = self
            .maximum_source_admission_us
            .max(snapshot.source_admission_max_us);
        self.maximum_poll_path_p99_us =
            self.maximum_poll_path_p99_us.max(snapshot.poll_path_p99_us);
        self.maximum_poll_path_us = self.maximum_poll_path_us.max(snapshot.poll_path_max_us);
        self.maximum_owner_apply_p99_us = self
            .maximum_owner_apply_p99_us
            .max(snapshot.owner_apply_p99_us);
        self.maximum_owner_apply_us = self.maximum_owner_apply_us.max(snapshot.owner_apply_max_us);
        self.maximum_gateway_mutation_p99_us = self
            .maximum_gateway_mutation_p99_us
            .max(snapshot.gateway_mutation_p99_us);
        self.maximum_gateway_mutation_us = self
            .maximum_gateway_mutation_us
            .max(snapshot.gateway_mutation_max_us);
        self.ordered_public_events_admitted = self
            .ordered_public_events_admitted
            .max(snapshot.ordered_public_events_admitted);
        self.maximum_ordered_public_queue_depth = self
            .maximum_ordered_public_queue_depth
            .max(snapshot.ordered_public_queue_peak);
        self.maximum_mandatory_source_age_ms = self.maximum_mandatory_source_age_ms.max(
            snapshot
                .mandatory_source_ages_ms
                .values()
                .copied()
                .max()
                .unwrap_or(0),
        );
        if snapshot.rollover_pending_enable && !self.previous_rollover_pending {
            self.rollover_count = self.rollover_count.saturating_add(1);
        }
        self.previous_rollover_pending = snapshot.rollover_pending_enable;
        if !snapshot.source_ready || !snapshot.private_stream_ready {
            self.degraded_observations = self.degraded_observations.saturating_add(1);
        }
        let mandatory_public_data_ready =
            snapshot.mandatory_public_data_ready || snapshot.source_ready;
        if !snapshot.private_stream_ready || !mandatory_public_data_ready {
            self.transport_degraded_observations =
                self.transport_degraded_observations.saturating_add(1);
        } else if !snapshot.source_ready {
            self.fail_closed_market_observations =
                self.fail_closed_market_observations.saturating_add(1);
        }
        let balance = snapshot.available_balance.raw();
        let portfolio = snapshot.portfolio_value.raw();
        self.starting_balance_micros.get_or_insert(balance);
        self.starting_portfolio_value_micros
            .get_or_insert(portfolio);
        self.ending_balance_micros = Some(balance);
        self.ending_portfolio_value_micros = Some(portfolio);
        self.minimum_balance_micros = Some(
            self.minimum_balance_micros
                .map_or(balance, |value| value.min(balance)),
        );
        self.maximum_balance_micros = Some(
            self.maximum_balance_micros
                .map_or(balance, |value| value.max(balance)),
        );
        self.minimum_portfolio_value_micros = Some(
            self.minimum_portfolio_value_micros
                .map_or(portfolio, |value| value.min(portfolio)),
        );
        self.maximum_portfolio_value_micros = Some(
            self.maximum_portfolio_value_micros
                .map_or(portfolio, |value| value.max(portfolio)),
        );
        if let Some(ticker) = &snapshot.active_ticker {
            self.tickers.insert(ticker.clone());
        }
        self.contract_generations
            .insert(snapshot.contract_generation);
        for order in &snapshot.owned_orders {
            self.client_order_ids.insert(order.client_order_id.clone());
            if let Some(exchange_order_id) = &order.exchange_order_id {
                self.exchange_order_ids.insert(exchange_order_id.clone());
            }
        }
        let allocation = snapshot.effective_allocation.raw();
        self.minimum_effective_allocation_micros = Some(
            self.minimum_effective_allocation_micros
                .map_or(allocation, |value| value.min(allocation)),
        );
        self.maximum_effective_allocation_micros = Some(
            self.maximum_effective_allocation_micros
                .map_or(allocation, |value| value.max(allocation)),
        );
        if let Some(quantity) = snapshot.computed_quantity {
            let quantity = quantity.raw();
            self.minimum_computed_quantity_centicontracts = Some(
                self.minimum_computed_quantity_centicontracts
                    .map_or(quantity, |value| value.min(quantity)),
            );
            self.maximum_computed_quantity_centicontracts = Some(
                self.maximum_computed_quantity_centicontracts
                    .map_or(quantity, |value| value.max(quantity)),
            );
        }
        if let Some(notional) = snapshot.computed_notional {
            let notional = notional.raw();
            self.minimum_computed_notional_micros = Some(
                self.minimum_computed_notional_micros
                    .map_or(notional, |value| value.min(notional)),
            );
            self.maximum_computed_notional_micros = Some(
                self.maximum_computed_notional_micros
                    .map_or(notional, |value| value.max(notional)),
            );
        }
        if let Some(fee) = snapshot.computed_fee {
            self.maximum_computed_fee_micros = Some(
                self.maximum_computed_fee_micros
                    .map_or(fee.raw(), |value| value.max(fee.raw())),
            );
        }
        if let Some(debit) = snapshot.computed_debit {
            self.maximum_computed_debit_micros = Some(
                self.maximum_computed_debit_micros
                    .map_or(debit.raw(), |value| value.max(debit.raw())),
            );
        }
        if let Some(overage) = snapshot.allocation_overage {
            self.maximum_allocation_overage_micros = Some(
                self.maximum_allocation_overage_micros
                    .map_or(overage.raw(), |value| value.max(overage.raw())),
            );
        }
        if snapshot.venue_minimum_promoted {
            self.venue_minimum_promotion_observations =
                self.venue_minimum_promotion_observations.saturating_add(1);
        }
        if snapshot.sizing_balance_constrained {
            self.balance_constrained_sizing_observations = self
                .balance_constrained_sizing_observations
                .saturating_add(1);
        }
        if snapshot.sizing_capacity_constrained {
            self.capacity_constrained_sizing_observations = self
                .capacity_constrained_sizing_observations
                .saturating_add(1);
        }
    }

    fn observe_event(&mut self, event: &str) {
        if let Some(client_order_id) = event
            .strip_prefix("Created(\"")
            .and_then(|value| value.strip_suffix("\")"))
        {
            self.client_order_ids.insert(client_order_id.to_owned());
        }
        if let Some(exchange_order_id) = event
            .strip_prefix("private user_order event received (")
            .and_then(|value| value.strip_suffix(')'))
        {
            self.exchange_order_ids.insert(exchange_order_id.to_owned());
        }
        if let Some(fill_id) = event
            .strip_prefix("private fill event received (")
            .and_then(|value| value.strip_suffix(')'))
        {
            self.fill_ids.insert(fill_id.to_owned());
        }
        let category = if event.contains("Created") || event.contains("created") {
            "created"
        } else if event.contains("Cancelled") || event.contains("cancelled") {
            "cancelled"
        } else if event.contains("Flattening") || event.contains("flattening") {
            "flattening"
        } else if event.contains("Flat") || event.contains("flat") {
            "flat"
        } else if event.contains("RateLimited") || event.contains("rate limit") {
            "rate_limited"
        } else if event.contains("Fault") || event.contains("fault") {
            "fault"
        } else {
            "other"
        };
        *self.event_counts.entry(category.to_owned()).or_default() += 1;
    }
}

struct Evidence {
    writer: BufWriter<File>,
}

impl Evidence {
    fn create(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("could not create evidence directory {}", parent.display())
            })?;
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| {
                format!(
                    "evidence path already exists or is unavailable: {}",
                    path.display()
                )
            })?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }

    fn write<T: Serialize>(&mut self, value: &T) -> anyhow::Result<()> {
        serde_json::to_writer(&mut self.writer, value).context("could not serialize evidence")?;
        self.writer
            .write_all(b"\n")
            .context("could not delimit evidence record")?;
        self.writer.flush().context("could not flush evidence")
    }

    fn sync(mut self) -> anyhow::Result<()> {
        self.writer
            .flush()
            .context("could not flush terminal evidence")?;
        self.writer
            .get_ref()
            .sync_all()
            .context("could not sync terminal evidence")
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

fn sha256(path: &Path) -> anyhow::Result<String> {
    let bytes = std::fs::read(path)
        .with_context(|| format!("could not read hash input {}", path.display()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn install_signal_watcher(interrupted: Arc<AtomicBool>) {
    thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
        else {
            return;
        };
        runtime.block_on(async move {
            #[cfg(unix)]
            {
                use tokio::signal::unix::{SignalKind, signal};
                let Ok(mut terminate) = signal(SignalKind::terminate()) else {
                    return;
                };
                tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        if result.is_ok() {
                            interrupted.store(true, Ordering::Release);
                        }
                    }
                    _ = terminate.recv() => interrupted.store(true, Ordering::Release),
                }
            }
            #[cfg(not(unix))]
            if tokio::signal::ctrl_c().await.is_ok() {
                interrupted.store(true, Ordering::Release);
            }
        });
    });
}

fn ready(snapshot: &UiSnapshot) -> bool {
    snapshot.runtime == "ReadyOff"
        && !snapshot.enabled
        && snapshot.can_enable
        && snapshot.source_ready
        && snapshot.private_stream_ready
        && snapshot.active_ticker.is_some()
        && snapshot.fault.is_none()
        && !snapshot.unowned_position_conflict
        && snapshot.ownership_ambiguity == Ambiguity::None
}

fn target_close_confirmed(snapshot: &UiSnapshot, target_ticker: &str) -> bool {
    let target_boundary_reached = snapshot.active_ticker.as_deref() != Some(target_ticker)
        || snapshot
            .time_to_close_ms
            .is_some_and(|remaining| remaining <= 0);
    target_boundary_reached
        && !snapshot.enabled
        && snapshot.yes_position.is_zero()
        && snapshot.no_position.is_zero()
        && snapshot
            .owned_orders
            .iter()
            .all(|order| order.remaining_quantity.is_zero())
        && snapshot.owned_lifecycle_side.is_none()
        && !snapshot.unowned_position_conflict
        && snapshot.ownership_ambiguity == Ambiguity::None
}

fn failure(
    snapshot: &UiSnapshot,
    ownership_ambiguity_since: &mut Option<Instant>,
    degraded_since: &mut Option<Instant>,
    rollover_since: &mut Option<Instant>,
) -> Option<String> {
    let private_event_is_reconciling = snapshot.fault.as_deref() == Some(PRIVATE_EVENT_RECONCILING);
    if snapshot.unowned_position_conflict
        && snapshot.ownership_ambiguity == Ambiguity::None
        && !private_event_is_reconciling
    {
        if snapshot.enabled
            && (exact_owned_lifecycle_split(snapshot)
                || completed_owned_flatten_pagination_split(snapshot))
        {
            // Kalshi's independently paginated order/fill/position reads can
            // expose either side of an owned entry or exit before the other
            // account endpoint catches up. This includes the final sale state:
            // owned fills already net to Flat and retire the lifecycle while
            // the position page still reports the just-sold quantity. The
            // owner stays fail-closed. Permit only the existing short window;
            // foreign or persistent exposure still invalidates.
            let since = ownership_ambiguity_since.get_or_insert_with(Instant::now);
            if since.elapsed() <= OWNERSHIP_AMBIGUITY_GRACE {
                return None;
            }
        }
        return Some("unowned position conflict".to_owned());
    }
    if snapshot.ownership_ambiguity != Ambiguity::None {
        // A create/cancel response can race a fill or private order update. The
        // owner is fail-closed while the durable identity is unresolved, so a
        // brief window for authoritative account reconciliation is normal
        // operation. Persistent ambiguity, lost authority, or an accompanying
        // runtime fault still invalidates the funded clock.
        let expected_private_reconciliation =
            snapshot.fault.as_deref() == Some(PRIVATE_EVENT_RECONCILING);
        if snapshot.enabled && (snapshot.fault.is_none() || expected_private_reconciliation) {
            let since = ownership_ambiguity_since.get_or_insert_with(Instant::now);
            if since.elapsed() <= OWNERSHIP_AMBIGUITY_GRACE {
                return None;
            }
        }
        return Some(format!(
            "ownership ambiguity: {:?}",
            snapshot.ownership_ambiguity
        ));
    }
    *ownership_ambiguity_since = None;
    if snapshot.rollover_pending_enable {
        if let Some(fault) = &snapshot.fault
            && fault != PRIVATE_STREAM_RECONNECTING
            && fault != PRIVATE_RECONCILIATION_UNAVAILABLE
        {
            return Some(format!("runtime fault during rollover: {fault}"));
        }
        let since = rollover_since.get_or_insert_with(Instant::now);
        if since.elapsed() > ROLLOVER_GRACE {
            return Some("market rollover did not restore On within 90 seconds".to_owned());
        }
        *degraded_since = None;
        return None;
    }
    *rollover_since = None;
    if let Some(fault) = &snapshot.fault
        && fault != PRIVATE_EVENT_RECONCILING
    {
        return Some(format!("runtime fault: {fault}"));
    }
    if !snapshot.enabled {
        return Some(format!(
            "operating authority was lost outside rollover: runtime={}",
            snapshot.runtime
        ));
    }
    // Executable geometry can temporarily admit only one outcome. That is not
    // a transport outage: the selected controller can still acquire the side
    // whose exact ask exists, while it declines only the absent side. The
    // dedicated public-data flag omits executable geometry; `source_ready`
    // remains a backwards-compatible stronger fallback for older snapshots.
    let mandatory_public_data_ready = snapshot.mandatory_public_data_ready || snapshot.source_ready;
    if !snapshot.private_stream_ready || !mandatory_public_data_ready {
        let since = degraded_since.get_or_insert_with(Instant::now);
        if since.elapsed() > DEGRADED_GRACE {
            return Some(
                "required public or private data stayed unavailable for more than 30 seconds"
                    .to_owned(),
            );
        }
    } else {
        // An enabled owner with fresh required transports can remain healthy
        // while available executable sides change. That is market geometry,
        // not a source outage and not a reason to restart the clock.
        *degraded_since = None;
    }
    None
}

fn exact_owned_lifecycle_split(snapshot: &UiSnapshot) -> bool {
    let Some(side) = snapshot.owned_lifecycle_side else {
        return false;
    };
    let Some(quantity) = snapshot.owned_lifecycle_quantity else {
        return false;
    };
    if quantity.is_zero() || snapshot.owned_lifecycle_candidate_id.is_none() {
        return false;
    }
    let (outcome, position, opposite_position) = match side {
        TargetSide::Yes => (
            bot_domain::Outcome::Yes,
            snapshot.yes_position,
            snapshot.no_position,
        ),
        TargetSide::No => (
            bot_domain::Outcome::No,
            snapshot.no_position,
            snapshot.yes_position,
        ),
        TargetSide::Flat => return false,
    };
    if !opposite_position.is_zero() {
        return false;
    }
    snapshot.owned_orders.iter().any(|order| {
        if order.outcome != outcome || order.requested_quantity != quantity {
            return false;
        }
        let account_position_matches_lifecycle = position == quantity;
        let filled_order_ahead_of_zero_position = position.is_zero()
            && order.filled_quantity == quantity
            && order.remaining_quantity.is_zero()
            && order.status == bot_domain::OrderStatus::Filled;
        // This covers both directions of each independently paginated split:
        // an exact lifecycle position with its owned entry/exit identity, or an
        // exact filled identity before the position endpoint reaches the next
        // phase. The caller still imposes a strict five-second ceiling.
        account_position_matches_lifecycle || filled_order_ahead_of_zero_position
    })
}

fn completed_owned_flatten_pagination_split(snapshot: &UiSnapshot) -> bool {
    snapshot.yes_position.is_zero()
        && snapshot.no_position.is_zero()
        && snapshot.owned_lifecycle_candidate_id.is_none()
        && snapshot.owned_lifecycle_side.is_none()
        && snapshot.owned_lifecycle_quantity.is_none()
        && snapshot
            .owned_orders
            .iter()
            .all(|order| order.remaining_quantity.is_zero())
        && snapshot.last_fill.is_some()
}

fn new_events(previous: &[String], current: &[String]) -> Vec<String> {
    let overlap = (0..=previous.len().min(current.len()))
        .rev()
        .find(|count| previous[previous.len().saturating_sub(*count)..] == current[..*count])
        .unwrap_or(0);
    current[overlap..].to_vec()
}

fn change_from_start(starting: Option<i64>, post_cleanup: i64) -> Option<i64> {
    starting.map(|starting| post_cleanup.saturating_sub(starting))
}

fn clean(session: &mut Session, evidence: &mut Evidence) -> (bool, UiSnapshot) {
    let started = Instant::now();
    let mut attempts = 0_u64;
    while started.elapsed() < CLEANUP_TIMEOUT {
        attempts = attempts.saturating_add(1);
        let result = session.shutdown().map_err(|error| error.to_string());
        session.poll();
        let snapshot = session.snapshot();
        let _ = evidence.write(&json!({
            "kind": "cleanup",
            "unix_ms": unix_ms(),
            "attempt": attempts,
            "result": result,
            "clean_off_flat": session.is_clean_for_exit(),
            "snapshot": snapshot,
        }));
        if session.is_clean_for_exit() {
            session.stop_source_tasks();
            return (true, session.snapshot());
        }
        thread::sleep(Duration::from_secs(1));
        session.poll();
    }
    session.stop_source_tasks();
    (false, session.snapshot())
}

pub fn run(
    mut session: Session,
    profile_path: &Path,
    evidence_path: &Path,
    funds: &str,
    duration_seconds: u64,
    require_fill: bool,
    through_active_close: bool,
    wait_for_fresh_contract: bool,
) -> anyhow::Result<()> {
    let poll_interval = session.recommended_poll_interval();
    let requested_funds = bot_domain::MoneyMicros::from_decimal(funds)
        .context("funded observation amount is not an exact decimal")?;
    ensure!(
        requested_funds.raw() > 0,
        "funded observation amount must be positive"
    );
    let mut evidence = Evidence::create(evidence_path)?;
    let executable =
        std::env::current_exe().context("could not identify observation executable")?;
    let interrupted = Arc::new(AtomicBool::new(false));
    install_signal_watcher(interrupted.clone());
    evidence.write(&json!({
        "kind": "header",
        "schema": "suite-funded-observation-v1",
        "profile_id": session.profile.stable_id,
        "profile_path": profile_path,
        "environment": session.snapshot().environment,
        "duration_seconds": duration_seconds,
        "funds_decimal": requested_funds.to_decimal(),
        "funds_micros": requested_funds.raw(),
        "require_fill": require_fill,
        "through_active_close": through_active_close,
        "wait_for_fresh_contract": wait_for_fresh_contract,
        "profile_sha256": sha256(profile_path)?,
        "executable_sha256": sha256(&executable)?,
        "started_unix_ms": unix_ms(),
    }))?;

    session.start_source_tasks();
    session
        .set_preferred_funds(funds)
        .context("could not install funded observation calibration")?;
    let readiness_started = Instant::now();
    let mut ready_snapshot = None;
    while readiness_started.elapsed() < READY_TIMEOUT {
        if interrupted.load(Ordering::Acquire) {
            break;
        }
        thread::sleep(poll_interval);
        session.poll();
        let snapshot = session.snapshot();
        if ready(&snapshot) {
            ready_snapshot = Some(snapshot);
            break;
        }
    }

    let mut reason = if interrupted.load(Ordering::Acquire) {
        Some("process interruption received before On".to_owned())
    } else if ready_snapshot.is_none() {
        let snapshot = session.snapshot();
        Some(format!(
            "readiness timeout: runtime={} public_ready={} private_ready={} can_enable={} fault={}",
            snapshot.runtime,
            snapshot.source_ready,
            snapshot.private_stream_ready,
            snapshot.can_enable,
            snapshot.fault.as_deref().unwrap_or("none")
        ))
    } else {
        None
    };
    let predecessor_ticker = ready_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.active_ticker.clone());
    if reason.is_none() && wait_for_fresh_contract {
        if let Some(predecessor) = predecessor_ticker.as_deref() {
            evidence.write(&json!({
                "kind": "fresh_contract_wait_start",
                "unix_ms": unix_ms(),
                "predecessor_ticker": predecessor,
            }))?;
            let wait_started = Instant::now();
            let wait_timeout = Duration::from_mins(20);
            let mut successor = None;
            while wait_started.elapsed() < wait_timeout {
                if interrupted.load(Ordering::Acquire) {
                    reason = Some(
                        "process interruption received while waiting for a fresh contract"
                            .to_owned(),
                    );
                    break;
                }
                thread::sleep(poll_interval);
                session.poll();
                let snapshot = session.snapshot();
                if snapshot
                    .active_ticker
                    .as_deref()
                    .is_some_and(|ticker| ticker != predecessor)
                    && snapshot
                        .time_to_close_ms
                        .is_some_and(|remaining| remaining >= FRESH_CONTRACT_MIN_REMAINING_MS)
                    && ready(&snapshot)
                {
                    successor = Some(snapshot);
                    break;
                }
            }
            if reason.is_none() {
                if let Some(snapshot) = successor {
                    evidence.write(&json!({
                        "kind": "fresh_contract_ready",
                        "unix_ms": unix_ms(),
                        "predecessor_ticker": predecessor,
                        "successor_ticker": snapshot.active_ticker.as_deref(),
                        "successor_time_to_close_ms": snapshot.time_to_close_ms,
                        "wait_elapsed_ms": u64::try_from(wait_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        "snapshot": &snapshot,
                    }))?;
                    ready_snapshot = Some(snapshot);
                } else {
                    reason = Some(format!(
                        "fresh-contract readiness timeout after predecessor {predecessor}"
                    ));
                }
            }
        } else {
            reason =
                Some("fresh-contract wait began without an active predecessor ticker".to_owned());
        }
    }
    let mut metrics = Metrics::default();
    let mut previous_events = Vec::new();
    let wall_started = Instant::now();
    let mut observed_duration = Duration::ZERO;
    let scored_ticker = ready_snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.active_ticker.clone());
    let mut observed_active_close = false;

    if reason.is_none() {
        if let Err(error) = session.set_enabled(true) {
            reason = Some(format!("On transition failed: {error}"));
        } else {
            session.poll();
            let snapshot = session.snapshot();
            if !snapshot.enabled {
                reason = Some(format!(
                    "On transition was not retained: runtime={}",
                    snapshot.runtime
                ));
            } else if snapshot.preferred_funds != requested_funds {
                reason = Some(format!(
                    "funds calibration mismatch: requested={} observed={}",
                    requested_funds, snapshot.preferred_funds
                ));
            }
        }
    }

    if reason.is_none() {
        let on_started = Instant::now();
        let mut next_sample = Instant::now();
        let mut next_monitor = Instant::now();
        let mut next_progress = Duration::from_mins(1);
        let mut ownership_ambiguity_since = None;
        let mut degraded_since = None;
        let mut rollover_since = None;
        while on_started.elapsed() < Duration::from_secs(duration_seconds) {
            if interrupted.load(Ordering::Acquire) {
                reason = Some("process interruption received during observation".to_owned());
                break;
            }
            thread::sleep(poll_interval);
            session.poll();
            observed_duration = on_started.elapsed();
            let now = Instant::now();
            if now < next_monitor {
                continue;
            }
            next_monitor = now + MONITOR_INTERVAL;
            let snapshot = session.snapshot();
            let target_close_reached = through_active_close
                && scored_ticker
                    .as_deref()
                    .is_some_and(|ticker| target_close_confirmed(&snapshot, ticker));
            let changed_before_close_confirmation = through_active_close
                && scored_ticker.as_deref().is_some_and(|ticker| {
                    snapshot.active_ticker.as_deref() != Some(ticker) && !target_close_reached
                });
            let failure_detail = if changed_before_close_confirmation {
                Some("active ticker changed before Off/Flat close confirmation".to_owned())
            } else if target_close_reached {
                None
            } else {
                failure(
                    &snapshot,
                    &mut ownership_ambiguity_since,
                    &mut degraded_since,
                    &mut rollover_since,
                )
            };
            if let Some(detail) = failure_detail {
                evidence.write(&json!({
                    "kind": "failure",
                    "elapsed_ms": u64::try_from(on_started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "unix_ms": unix_ms(),
                    "reason": detail,
                    "snapshot": &snapshot,
                }))?;
                reason = Some(detail);
                break;
            }
            if Instant::now() >= next_sample {
                let elapsed_ms =
                    u64::try_from(on_started.elapsed().as_millis()).unwrap_or(u64::MAX);
                metrics.observe(&snapshot);
                for event in new_events(&previous_events, &snapshot.latest_events) {
                    metrics.observe_event(&event);
                    evidence.write(&json!({
                        "kind": "event",
                        "elapsed_ms": elapsed_ms,
                        "unix_ms": unix_ms(),
                        "event": event,
                    }))?;
                }
                previous_events.clone_from(&snapshot.latest_events);
                evidence.write(&json!({
                    "kind": "sample",
                    "elapsed_ms": elapsed_ms,
                    "unix_ms": unix_ms(),
                    "snapshot": snapshot,
                }))?;
                next_sample += SAMPLE_INTERVAL;
            }
            if target_close_reached {
                observed_active_close = true;
                break;
            }
            if observed_duration >= next_progress {
                println!(
                    "profile={} observed={}s/{}s runtime={} ticker={} position_yes={} position_no={} orders={}",
                    session.profile.stable_id,
                    observed_duration.as_secs(),
                    duration_seconds,
                    snapshot.runtime,
                    snapshot.active_ticker.as_deref().unwrap_or("none"),
                    snapshot.yes_position,
                    snapshot.no_position,
                    snapshot.owned_orders.len(),
                );
                next_progress += Duration::from_mins(1);
            }
        }
        observed_duration = on_started
            .elapsed()
            .min(Duration::from_secs(duration_seconds));
    }

    if reason.is_none() && through_active_close && !observed_active_close {
        reason = Some(
            "active contract close was not confirmed before the observation watchdog".to_owned(),
        );
    }

    let pre_cleanup = session.snapshot();
    metrics.observe(&pre_cleanup);
    if reason.is_none() && require_fill && metrics.fill_ids.is_empty() {
        reason = Some(format!(
            "zero fills during the complete {duration_seconds}-second observation"
        ));
    }
    let (clean_off_flat, post_cleanup) = clean(&mut session, &mut evidence);
    let status = if !clean_off_flat {
        "BLOCKED"
    } else if reason.is_some() {
        "INVALID"
    } else {
        "PASS"
    };
    if !clean_off_flat && reason.is_none() {
        reason = Some("cleanup did not confirm Off/Flat before timeout".to_owned());
    }
    evidence.write(&json!({
        "kind": "terminal",
        "status": status,
        "reason": reason,
        "profile_id": session.profile.stable_id,
        "duration_required_ms": duration_seconds.saturating_mul(1000),
        "duration_observed_ms": u64::try_from(observed_duration.as_millis()).unwrap_or(u64::MAX),
        "wall_duration_ms": u64::try_from(wall_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "funds_decimal": requested_funds.to_decimal(),
        "funds_micros": requested_funds.raw(),
        "require_fill": require_fill,
        "through_active_close": through_active_close,
        "wait_for_fresh_contract": wait_for_fresh_contract,
        "predecessor_ticker": predecessor_ticker,
        "scored_ticker": scored_ticker,
        "observed_active_close": observed_active_close,
        "under_trading": metrics.fill_ids.len() == 1,
        "zero_trading": metrics.fill_ids.is_empty(),
        "balance_change_micros": change_from_start(metrics.starting_balance_micros, post_cleanup.available_balance.raw()),
        "portfolio_value_change_micros": change_from_start(metrics.starting_portfolio_value_micros, post_cleanup.portfolio_value.raw()),
        "clean_off_flat": clean_off_flat,
        "metrics": metrics,
        "pre_cleanup_snapshot": pre_cleanup,
        "post_cleanup_snapshot": post_cleanup,
        "finished_unix_ms": unix_ms(),
    }))?;
    evidence.sync()?;
    if status == "PASS" {
        println!(
            "profile={} status=PASS observed={}s clean_off_flat=true evidence={}",
            session.profile.stable_id,
            observed_duration.as_secs(),
            evidence_path.display()
        );
        Ok(())
    } else {
        bail!(
            "funded observation ended {status}: {}",
            reason
                .as_deref()
                .unwrap_or("cleanup could not be confirmed")
        )
    }
}

#[cfg(test)]
mod funded_observation_regressions {
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant};

    use bot_domain::{
        Ambiguity, OrderAction, OrderStatus, Outcome, OwnedOrder, PriceMicros,
        QuantityCenticontracts, SourceStatus, TargetSide, UiSnapshot,
    };

    #[test]
    fn terminal_change_uses_post_cleanup_account_truth() {
        assert_eq!(
            super::change_from_start(Some(20_870_000), 20_860_000),
            Some(-10_000)
        );
        assert_eq!(super::change_from_start(None, 20_860_000), None);
    }

    use super::{
        DEGRADED_GRACE, Metrics, OWNERSHIP_AMBIGUITY_GRACE, failure, target_close_confirmed,
    };

    #[test]
    fn active_close_requires_a_reached_boundary_with_off_flat_account_truth() {
        let mut snapshot = UiSnapshot {
            active_ticker: Some("TARGET".to_owned()),
            time_to_close_ms: Some(0),
            ..UiSnapshot::default()
        };
        assert!(target_close_confirmed(&snapshot, "TARGET"));

        snapshot.enabled = true;
        assert!(!target_close_confirmed(&snapshot, "TARGET"));
        snapshot.enabled = false;
        snapshot.yes_position = QuantityCenticontracts::from_decimal("0.01").unwrap();
        assert!(!target_close_confirmed(&snapshot, "TARGET"));

        snapshot.yes_position = QuantityCenticontracts::ZERO;
        snapshot.time_to_close_ms = Some(1);
        assert!(!target_close_confirmed(&snapshot, "TARGET"));
        snapshot.active_ticker = Some("SUCCESSOR".to_owned());
        assert!(target_close_confirmed(&snapshot, "TARGET"));
    }

    #[test]
    fn fresh_one_sided_market_remains_valid_fail_closed_observation_time() {
        let mut snapshot = UiSnapshot {
            runtime: "TradingOn".to_owned(),
            enabled: true,
            source_ready: false,
            private_stream_ready: true,
            ..UiSnapshot::default()
        };
        snapshot
            .mandatory_source_ages_ms
            .insert("kalshi-active-market".to_owned(), 10);
        snapshot.source_statuses =
            BTreeMap::from([("kalshi-active-market".to_owned(), SourceStatus::Ready)]);
        assert_eq!(failure(&snapshot, &mut None, &mut None, &mut None), None);
    }

    #[test]
    fn persistent_one_sided_book_is_not_a_public_data_outage() {
        let one_sided = UiSnapshot {
            runtime: "TradingOn".to_owned(),
            enabled: true,
            mandatory_public_data_ready: true,
            source_ready: false,
            private_stream_ready: true,
            market_yes_bid: None,
            market_yes_ask: Some(PriceMicros::from_decimal("0.001").unwrap()),
            strategy_reason:
                "market close boundary; this contract generation is entry-locked and exposure is flattening"
                    .to_owned(),
            ..UiSnapshot::default()
        };
        let preaged = Instant::now()
            .checked_sub(DEGRADED_GRACE + Duration::from_secs(1))
            .expect("the test process has run for more than 31 seconds");
        let mut degraded_since = Some(preaged);

        assert_eq!(
            failure(&one_sided, &mut None, &mut degraded_since, &mut None),
            None
        );
        assert_eq!(degraded_since, None);

        let unavailable = UiSnapshot {
            mandatory_public_data_ready: false,
            source_ready: false,
            ..one_sided
        };
        let mut degraded_since = Some(preaged);
        assert_eq!(
            failure(&unavailable, &mut None, &mut degraded_since, &mut None).as_deref(),
            Some("required public or private data stayed unavailable for more than 30 seconds")
        );
    }

    #[test]
    fn supplemental_diagnostic_outage_cannot_override_required_source_readiness() {
        let snapshot = UiSnapshot {
            runtime: "TradingOn".to_owned(),
            enabled: true,
            source_ready: true,
            private_stream_ready: true,
            mandatory_source_ages_ms: BTreeMap::from([
                ("kalshi-active-market".to_owned(), 10),
                ("supplemental-mesh/unavailable".to_owned(), 50_000),
            ]),
            source_statuses: BTreeMap::from([
                ("kalshi-active-market".to_owned(), SourceStatus::Ready),
                (
                    "supplemental-mesh/unavailable".to_owned(),
                    SourceStatus::Faulted,
                ),
            ]),
            ..UiSnapshot::default()
        };
        let mut degraded_since = Some(
            Instant::now()
                .checked_sub(DEGRADED_GRACE + Duration::from_secs(1))
                .expect("the test process has run for more than 31 seconds"),
        );

        assert_eq!(
            failure(&snapshot, &mut None, &mut degraded_since, &mut None),
            None
        );
        assert_eq!(degraded_since, None);
    }

    #[test]
    fn clean_rollover_allows_only_expected_private_truth_transition_faults() {
        let mut snapshot = UiSnapshot {
            runtime: "Connecting".to_owned(),
            enabled: false,
            rollover_pending_enable: true,
            fault: Some(super::PRIVATE_STREAM_RECONNECTING.to_owned()),
            ..UiSnapshot::default()
        };
        assert_eq!(failure(&snapshot, &mut None, &mut None, &mut None), None);

        snapshot.fault = Some("production runtime failed: unexpected defect".to_owned());
        assert_eq!(
            failure(&snapshot, &mut None, &mut None, &mut None).as_deref(),
            Some("runtime fault during rollover: production runtime failed: unexpected defect")
        );
    }

    #[test]
    fn expected_private_event_reconciliation_window_keeps_live_clock_running() {
        let snapshot = UiSnapshot {
            runtime: "TradingOn".to_owned(),
            enabled: true,
            source_ready: true,
            private_stream_ready: false,
            fault: Some(super::PRIVATE_EVENT_RECONCILING.to_owned()),
            ..UiSnapshot::default()
        };
        let mut degraded_since = None;

        assert_eq!(
            failure(&snapshot, &mut None, &mut degraded_since, &mut None),
            None
        );
        assert!(degraded_since.is_some());

        let mut timed_out = snapshot;
        timed_out.enabled = false;
        timed_out.fault = Some(
            "private account event reconciliation timed out; trading stopped until a matching account view arrives"
                .to_owned(),
        );
        assert!(
            failure(&timed_out, &mut None, &mut None, &mut None)
                .is_some_and(|reason| reason.contains("timed out"))
        );
    }

    #[test]
    fn split_account_view_gets_grace_only_during_expected_private_reconciliation() {
        let mut snapshot = UiSnapshot {
            runtime: "TradingOn".to_owned(),
            enabled: true,
            source_ready: true,
            private_stream_ready: false,
            unowned_position_conflict: true,
            fault: Some(super::PRIVATE_EVENT_RECONCILING.to_owned()),
            ..UiSnapshot::default()
        };

        assert_eq!(failure(&snapshot, &mut None, &mut None, &mut None), None);

        snapshot.fault = None;
        assert_eq!(
            failure(&snapshot, &mut None, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn exact_owned_entry_split_gets_only_bounded_grace() {
        let quantity = QuantityCenticontracts::from_decimal("0.24").unwrap();
        let mut snapshot = UiSnapshot {
            enabled: true,
            runtime: "TradingOn".to_owned(),
            unowned_position_conflict: true,
            no_position: quantity,
            owned_lifecycle_candidate_id: Some("btc:owned:no".to_owned()),
            owned_lifecycle_side: Some(TargetSide::No),
            owned_lifecycle_quantity: Some(quantity),
            owned_orders: vec![OwnedOrder {
                bot_id: "btc-latency-rescue".to_owned(),
                client_order_id: "btc-owned-entry".to_owned(),
                exchange_order_id: Some("exchange-owned-entry".to_owned()),
                market_ticker: "KXBTC15M-TEST".to_owned(),
                outcome: Outcome::No,
                action: OrderAction::Buy,
                price: PriceMicros::from_decimal("0.41").unwrap(),
                requested_quantity: quantity,
                filled_quantity: QuantityCenticontracts::ZERO,
                remaining_quantity: quantity,
                status: OrderStatus::Open,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            }],
            ..UiSnapshot::default()
        };
        let mut conflict_since = None;

        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None),
            None
        );
        assert!(conflict_since.is_some());

        snapshot.owned_lifecycle_quantity =
            Some(QuantityCenticontracts::from_decimal("0.25").unwrap());
        assert_eq!(
            failure(&snapshot, &mut None, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );

        snapshot.owned_lifecycle_quantity = Some(quantity);
        conflict_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn filled_exact_owned_entry_before_position_gets_only_bounded_grace() {
        let quantity = QuantityCenticontracts::from_decimal("0.67").unwrap();
        let snapshot = UiSnapshot {
            enabled: true,
            runtime: "TradingOn".to_owned(),
            unowned_position_conflict: true,
            no_position: QuantityCenticontracts::ZERO,
            owned_lifecycle_candidate_id: Some("btc:owned:no:filled".to_owned()),
            owned_lifecycle_side: Some(TargetSide::No),
            owned_lifecycle_quantity: Some(quantity),
            owned_orders: vec![OwnedOrder {
                bot_id: "btc-latency-rescue".to_owned(),
                client_order_id: "btc-owned-filled-entry".to_owned(),
                exchange_order_id: Some("exchange-owned-filled-entry".to_owned()),
                market_ticker: "KXBTC15M-TEST".to_owned(),
                outcome: Outcome::No,
                action: OrderAction::Buy,
                price: PriceMicros::from_decimal("0.15").unwrap(),
                requested_quantity: quantity,
                filled_quantity: quantity,
                remaining_quantity: QuantityCenticontracts::ZERO,
                status: OrderStatus::Filled,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            }],
            ..UiSnapshot::default()
        };
        let mut conflict_since = None;

        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None),
            None
        );
        assert!(conflict_since.is_some());

        conflict_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn completed_owned_sale_position_page_lag_gets_only_bounded_grace() {
        let snapshot = UiSnapshot {
            enabled: true,
            runtime: "TradingOn".to_owned(),
            source_ready: true,
            private_stream_ready: true,
            yes_position: QuantityCenticontracts::ZERO,
            no_position: QuantityCenticontracts::ZERO,
            owned_lifecycle_candidate_id: None,
            owned_lifecycle_side: None,
            owned_lifecycle_quantity: None,
            owned_orders: Vec::new(),
            last_fill: Some("owned-sale-fill".to_owned()),
            unowned_position_conflict: true,
            ..UiSnapshot::default()
        };
        let mut conflict_since = None;

        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None),
            None
        );
        assert!(conflict_since.is_some());

        conflict_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn exact_owned_exit_before_position_zero_gets_only_bounded_grace() {
        let quantity = QuantityCenticontracts::from_decimal("0.50").unwrap();
        let mut snapshot = UiSnapshot {
            enabled: true,
            runtime: "TradingOn".to_owned(),
            unowned_position_conflict: true,
            no_position: quantity,
            owned_lifecycle_candidate_id: Some("btc:owned:no:exit".to_owned()),
            owned_lifecycle_side: Some(TargetSide::No),
            owned_lifecycle_quantity: Some(quantity),
            owned_orders: vec![OwnedOrder {
                bot_id: "btc-latency-rescue".to_owned(),
                client_order_id: "btc-owned-exit".to_owned(),
                exchange_order_id: Some("exchange-owned-exit".to_owned()),
                market_ticker: "KXBTC15M-TEST".to_owned(),
                outcome: Outcome::No,
                action: OrderAction::Sell,
                price: PriceMicros::from_decimal("0.21").unwrap(),
                requested_quantity: quantity,
                filled_quantity: QuantityCenticontracts::ZERO,
                remaining_quantity: quantity,
                status: OrderStatus::Open,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            }],
            ..UiSnapshot::default()
        };
        let mut conflict_since = None;

        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None),
            None
        );
        assert!(conflict_since.is_some());

        snapshot.owned_orders[0].requested_quantity =
            QuantityCenticontracts::from_decimal("0.49").unwrap();
        assert_eq!(
            failure(&snapshot, &mut None, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );

        snapshot.owned_orders[0].requested_quantity = quantity;
        conflict_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn exact_filled_entry_and_matching_position_get_only_bounded_grace() {
        let quantity = QuantityCenticontracts::from_decimal("1.82").unwrap();
        let snapshot = UiSnapshot {
            enabled: true,
            runtime: "TradingOn".to_owned(),
            unowned_position_conflict: true,
            yes_position: quantity,
            owned_lifecycle_candidate_id: Some("btc:owned:yes:filled".to_owned()),
            owned_lifecycle_side: Some(TargetSide::Yes),
            owned_lifecycle_quantity: Some(quantity),
            owned_orders: vec![OwnedOrder {
                bot_id: "btc-latency-rescue".to_owned(),
                client_order_id: "btc-owned-matching-entry".to_owned(),
                exchange_order_id: Some("exchange-owned-matching-entry".to_owned()),
                market_ticker: "KXBTC15M-TEST".to_owned(),
                outcome: Outcome::Yes,
                action: OrderAction::Buy,
                price: PriceMicros::from_decimal("0.055").unwrap(),
                requested_quantity: quantity,
                filled_quantity: quantity,
                remaining_quantity: QuantityCenticontracts::ZERO,
                status: OrderStatus::Filled,
                ambiguity: Ambiguity::None,
                intent_version: 1,
            }],
            ..UiSnapshot::default()
        };
        let mut conflict_since = None;

        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None),
            None
        );
        assert!(conflict_since.is_some());

        conflict_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut conflict_since, &mut None, &mut None).as_deref(),
            Some("unowned position conflict")
        );
    }

    #[test]
    fn filled_flatten_identity_gives_split_account_view_only_bounded_grace() {
        let snapshot = UiSnapshot {
            runtime: "Stopping".to_owned(),
            enabled: true,
            source_ready: true,
            private_stream_ready: true,
            unowned_position_conflict: true,
            ownership_ambiguity: Ambiguity::CreateUnknown,
            ..UiSnapshot::default()
        };
        let mut ambiguity_since = None;

        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None),
            None
        );
        assert!(ambiguity_since.is_some());

        ambiguity_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None).as_deref(),
            Some("ownership ambiguity: CreateUnknown")
        );
    }

    #[test]
    fn transient_cancel_race_gets_only_bounded_authoritative_reconciliation_time() {
        let mut snapshot = UiSnapshot {
            runtime: "Stopping".to_owned(),
            enabled: true,
            source_ready: false,
            private_stream_ready: true,
            ownership_ambiguity: Ambiguity::CancelUnknown,
            ..UiSnapshot::default()
        };
        let mut ambiguity_since = None;

        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None,),
            None
        );
        assert!(ambiguity_since.is_some());

        ambiguity_since =
            Instant::now().checked_sub(OWNERSHIP_AMBIGUITY_GRACE + Duration::from_millis(1));
        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None,).as_deref(),
            Some("ownership ambiguity: CancelUnknown")
        );

        snapshot.ownership_ambiguity = Ambiguity::None;
        snapshot.runtime = "TradingOn".to_owned();
        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None,),
            None
        );
        assert!(ambiguity_since.is_none());
    }

    #[test]
    fn funded_metrics_capture_transient_order_and_every_private_fill_identity() {
        let mut metrics = Metrics::default();

        metrics.observe_event("Created(\"btc-order-1\")");
        metrics.observe_event("private user_order event received (exchange-order-1)");
        metrics.observe_event("private fill event received (fill-1)");
        metrics.observe_event("private fill event received (fill-2)");
        metrics.observe_event("private fill event received (fill-2)");

        assert_eq!(metrics.client_order_ids.len(), 1);
        assert!(metrics.client_order_ids.contains("btc-order-1"));
        assert_eq!(metrics.exchange_order_ids.len(), 1);
        assert!(metrics.exchange_order_ids.contains("exchange-order-1"));
        assert_eq!(metrics.fill_ids.len(), 2);
        assert!(metrics.fill_ids.contains("fill-1"));
        assert!(metrics.fill_ids.contains("fill-2"));
    }

    #[test]
    fn cancel_fill_race_gets_grace_while_private_rest_confirmation_is_pending() {
        let snapshot = UiSnapshot {
            runtime: "Stopping".to_owned(),
            enabled: true,
            source_ready: false,
            private_stream_ready: false,
            ownership_ambiguity: Ambiguity::CancelUnknown,
            fault: Some(super::PRIVATE_EVENT_RECONCILING.to_owned()),
            ..UiSnapshot::default()
        };
        let mut ambiguity_since = None;

        assert_eq!(
            failure(&snapshot, &mut ambiguity_since, &mut None, &mut None,),
            None
        );
        assert!(ambiguity_since.is_some());
    }

    #[test]
    fn historical_last_fill_does_not_satisfy_the_current_funded_observation() {
        let mut metrics = Metrics::default();
        let snapshot = UiSnapshot {
            last_fill: Some("historical-fill".to_owned()),
            ..UiSnapshot::default()
        };

        metrics.observe(&snapshot);

        assert!(metrics.fill_ids.is_empty());
    }
}
