use std::collections::{BTreeMap, BTreeSet, VecDeque};

use sha2::{Digest, Sha256};

use super::{CausalCut, CoreError, OwnerHeader, finite};

const MAX_OPEN_ORDERS: usize = 64;
const MAX_BANDS_PER_SIDE: usize = 16;
const MAX_PRIVATE_IDENTITIES: usize = 4_096;
const MAX_CONSUMED_INTENTS: usize = 64;
const MAX_DIAGNOSTICS: usize = 256;
const PROBABILITY_SCALE: u64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Side {
    Yes,
    No,
}

impl Side {
    const fn sign(self) -> i64 {
        match self {
            Self::Yes => 1,
            Self::No => -1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OrderRole {
    Acquire,
    Reduce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TimeInForce {
    Fok,
    Ioc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleIdentity {
    pub engine_id: String,
    pub generation: u64,
    pub lifecycle_id: String,
    pub side: Side,
    pub birth_ns: u64,
    pub horizon_ns: u64,
    pub expiry_ns: u64,
    pub geometry_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpstreamCandidate {
    pub candidate_id: String,
    pub lifecycle: LifecycleIdentity,
    pub desired_exposure_centis: i64,
    pub probability: f64,
    pub uncertainty_per_contract_micros: i64,
    pub economic_margin_per_contract_micros: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpstreamTargetPrimitive {
    pub target_id: String,
    pub forecast_revision: u64,
    pub book_version: u64,
    pub slot_revision: u64,
    pub forecast_event_id: String,
    pub book_event_id: String,
    pub market_ticker: String,
    pub rule_digest: [u8; 32],
    pub operator_limit_digest: [u8; 32],
    pub admission_ns: u64,
    pub candidate: UpstreamCandidate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceBand {
    pub band_id: String,
    pub price_micros: i64,
    pub quantity_centis: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillMoment {
    pub filled_centis: i64,
    pub probability_millionths: u64,
    pub conditional_price_micros: i64,
    pub conditional_fee_micros: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionBookPrimitive {
    pub version: u64,
    pub event_id: String,
    pub market_ticker: String,
    pub rule_digest: [u8; 32],
    pub operator_limit_digest: [u8; 32],
    pub admission_ns: u64,
    pub yes_asks: Vec<PriceBand>,
    pub yes_bids: Vec<PriceBand>,
    pub no_asks: Vec<PriceBand>,
    pub no_bids: Vec<PriceBand>,
    pub fok_fill_moments: Vec<FillMoment>,
    pub ioc_fill_moments: Vec<FillMoment>,
    pub unseen_slippage_per_contract_micros: i64,
    pub arrival_cost_per_contract_micros: i64,
    pub cancel_remainder_per_contract_micros: i64,
    pub send_to_ack_q90_ns: u64,
    pub tif_timeout_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOrderPrimitive {
    pub order_id: String,
    pub client_id: String,
    pub intent_id: String,
    pub side: Side,
    pub role: OrderRole,
    pub remaining_centis: i64,
    pub requested_centis: i64,
    pub limit_price_micros: i64,
    pub tif: TimeInForce,
    pub target_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSnapshotPrimitive {
    pub snapshot_id: String,
    pub account_id: String,
    pub subaccount_id: String,
    pub generation: u64,
    pub admission_ns: u64,
    pub complete: bool,
    pub exposure_centis: i64,
    pub cumulative_cash_micros: i64,
    pub cumulative_fees_micros: i64,
    pub lifecycle: Option<LifecycleIdentity>,
    pub open_orders: Vec<OpenOrderPrimitive>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateEventKind {
    Fill,
    Reject,
    Cancel,
    Timeout,
    Gap,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateEventPrimitive {
    pub event_id: String,
    pub contract_generation: u64,
    pub account_id: String,
    pub subaccount_id: String,
    pub connection_generation: u64,
    pub sequence: u64,
    pub kind: PrivateEventKind,
    pub intent_id: String,
    pub order_id: String,
    pub client_id: String,
    pub side: Side,
    pub role: OrderRole,
    pub requested_centis: i64,
    pub filled_centis: i64,
    pub remaining_centis: i64,
    pub fill_price_micros: i64,
    pub signed_fee_micros: i64,
    pub authoritative_exposure_centis: i64,
    pub cumulative_cash_micros: i64,
    pub cumulative_fees_micros: i64,
    pub reconciliation_generation: u64,
    pub truth_complete: bool,
    pub ambiguous: bool,
    pub acknowledgement_ns: u64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionPrimitives {
    pub cut: CausalCut,
    pub account_id: String,
    pub subaccount_id: String,
    pub target: Option<UpstreamTargetPrimitive>,
    pub book: ExecutionBookPrimitive,
    pub snapshot: Option<AccountSnapshotPrimitive>,
    pub private_events: Vec<PrivateEventPrimitive>,
    pub measured_reconciliation_cost_micros: i64,
    pub measured_reconciliation_q90_ns: u64,
    pub mandatory_private_valid: bool,
    pub private_overflow: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ActionKind {
    Reconcile,
    Cancel,
    Submit,
    Wait,
    NoAction,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActionScore {
    pub action_id: String,
    pub kind: ActionKind,
    pub side: Option<Side>,
    pub role: Option<OrderRole>,
    pub quantity_centis: i64,
    pub price_micros: i64,
    pub tif: Option<TimeInForce>,
    pub exposure_term: f64,
    pub cost_term: f64,
    pub time_term: f64,
    pub ambiguity_term: f64,
    pub objective: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingIntent {
    pub intent_id: String,
    pub order_id: String,
    pub client_id: String,
    pub account_id: String,
    pub subaccount_id: String,
    pub action_generation: u64,
    pub target_id: String,
    pub role: OrderRole,
    pub side: Side,
    pub requested_centis: i64,
    pub limit_price_micros: i64,
    pub tif: TimeInForce,
    pub decision_ns: u64,
    pub send_ns: u64,
    pub lifecycle: LifecycleIdentity,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutput {
    pub header: OwnerHeader,
    pub actual_exposure_centis: i64,
    pub effective_exposure_centis: i64,
    pub target_exposure_centis: i64,
    pub exposure_error_centis: i64,
    pub selected: ActionScore,
    pub pending: Option<PendingIntent>,
    pub off: bool,
    pub reconcile_required_after_ns: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct BtcExecutionCore {
    header: OwnerHeader,
    account_id: Option<String>,
    subaccount_id: Option<String>,
    book_version: u64,
    book_digest: Option<[u8; 32]>,
    target_slot_revision: u64,
    target_digest: Option<[u8; 32]>,
    actual_exposure_centis: i64,
    cumulative_cash_micros: i64,
    cumulative_fees_micros: i64,
    lifecycle: Option<LifecycleIdentity>,
    open_orders: Vec<OpenOrderPrimitive>,
    pending: Option<PendingIntent>,
    consumed_private: BTreeMap<String, [u8; 32]>,
    snapshot_replay: BTreeMap<String, [u8; 32]>,
    consumed_intents: BTreeSet<String>,
    connection_generation: u64,
    private_sequence: u64,
    reconciliation_generation: u64,
    last_snapshot_admission_ns: Option<u64>,
    off: bool,
    reconcile_required_after_ns: Option<u64>,
    flat_ack_ns: Option<u64>,
    action_generation: u64,
    diagnostics: VecDeque<ActionScore>,
    ambiguity_rows: BTreeMap<(OrderRole, Side, TimeInForce, u8), (u64, u64)>,
}

impl Default for BtcExecutionCore {
    fn default() -> Self {
        Self {
            header: OwnerHeader::default(),
            account_id: None,
            subaccount_id: None,
            book_version: 0,
            book_digest: None,
            target_slot_revision: 0,
            target_digest: None,
            actual_exposure_centis: 0,
            cumulative_cash_micros: 0,
            cumulative_fees_micros: 0,
            lifecycle: None,
            open_orders: Vec::new(),
            pending: None,
            consumed_private: BTreeMap::new(),
            snapshot_replay: BTreeMap::new(),
            consumed_intents: BTreeSet::new(),
            connection_generation: 0,
            private_sequence: 0,
            reconciliation_generation: 0,
            last_snapshot_admission_ns: None,
            off: true,
            reconcile_required_after_ns: None,
            flat_ack_ns: None,
            action_generation: 0,
            diagnostics: VecDeque::new(),
            ambiguity_rows: BTreeMap::new(),
        }
    }
}

impl BtcExecutionCore {
    pub fn advance(
        &mut self,
        primitives: &ExecutionPrimitives,
    ) -> Result<ExecutionOutput, CoreError> {
        let disposition = self.header.classify(primitives.cut)?;
        validate_primitives(primitives)?;
        if matches!(disposition, super::CutDisposition::ResetGeneration) {
            self.reset_generation();
            self.header.reset(primitives.cut);
            return Err(CoreError::MissingMandatoryTruth);
        }
        let mut staged = self.clone();
        let output = staged.advance_validated(primitives)?;
        *self = staged;
        Ok(output)
    }

    fn advance_validated(
        &mut self,
        primitives: &ExecutionPrimitives,
    ) -> Result<ExecutionOutput, CoreError> {
        self.bind_account(&primitives.account_id, &primitives.subaccount_id)?;
        self.bind_book(&primitives.book)?;
        if primitives.private_overflow {
            self.off = true;
            self.reconcile_required_after_ns = Some(primitives.cut.cut_ns);
        }
        self.apply_private_events(primitives)?;
        if let Some(snapshot) = &primitives.snapshot {
            self.apply_snapshot(snapshot)?;
        }
        if !primitives.mandatory_private_valid {
            self.off = true;
        }
        let target = validate_target_binding(primitives.target.as_ref(), &primitives.book)?;
        self.bind_target(target)?;
        let target_exposure = target.map_or(0, |row| row.candidate.desired_exposure_centis);
        let effective = effective_exposure(
            self.actual_exposure_centis,
            &self.open_orders,
            self.pending.as_ref(),
        )?;
        let error = target_exposure.saturating_sub(effective);
        let actions =
            self.build_action_bank(primitives, target, target_exposure, effective, error)?;
        let selected = select_action(actions)?;
        self.action_generation = self.action_generation.saturating_add(1);
        if selected.kind == ActionKind::Submit {
            self.install_pending(
                &selected,
                target.ok_or(CoreError::MissingMandatoryTruth)?,
                primitives.cut,
            )?;
        }
        self.diagnostics.push_back(selected.clone());
        while self.diagnostics.len() > MAX_DIAGNOSTICS {
            self.diagnostics.pop_front();
        }
        self.header.commit(primitives.cut, !self.off);
        Ok(ExecutionOutput {
            header: self.header,
            actual_exposure_centis: self.actual_exposure_centis,
            effective_exposure_centis: effective,
            target_exposure_centis: target_exposure,
            exposure_error_centis: error,
            selected,
            pending: self.pending.clone(),
            off: self.off,
            reconcile_required_after_ns: self.reconcile_required_after_ns,
        })
    }

    fn bind_account(&mut self, account_id: &str, subaccount_id: &str) -> Result<(), CoreError> {
        if account_id.is_empty() || subaccount_id.is_empty() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        if let Some(existing) = &self.account_id {
            if existing != account_id {
                return Err(CoreError::ConflictingReplay);
            }
        } else {
            self.account_id = Some(account_id.to_owned());
        }
        if let Some(existing) = &self.subaccount_id {
            if existing != subaccount_id {
                return Err(CoreError::ConflictingReplay);
            }
        } else {
            self.subaccount_id = Some(subaccount_id.to_owned());
        }
        Ok(())
    }

    fn bind_book(&mut self, book: &ExecutionBookPrimitive) -> Result<(), CoreError> {
        let digest: [u8; 32] = Sha256::digest(format!("{book:?}")).into();
        if book.version < self.book_version {
            return Err(CoreError::InvalidGeneration);
        }
        if book.version == self.book_version && self.book_version != 0 {
            return if self.book_digest == Some(digest) {
                Ok(())
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self
            .header
            .last_cut_ns
            .is_some_and(|last_cut| book.admission_ns <= last_cut)
        {
            return Err(CoreError::InvalidCut);
        }
        self.book_version = book.version;
        self.book_digest = Some(digest);
        Ok(())
    }

    fn bind_target(&mut self, target: Option<&UpstreamTargetPrimitive>) -> Result<(), CoreError> {
        let Some(target) = target else {
            return Ok(());
        };
        let digest: [u8; 32] = Sha256::digest(format!("{target:?}")).into();
        if target.slot_revision < self.target_slot_revision {
            return Err(CoreError::InvalidGeneration);
        }
        if target.slot_revision == self.target_slot_revision && self.target_slot_revision != 0 {
            return if self.target_digest == Some(digest) {
                Ok(())
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self
            .header
            .last_cut_ns
            .is_some_and(|prior| target.admission_ns <= prior)
        {
            return Err(CoreError::InvalidCut);
        }
        self.target_slot_revision = target.slot_revision;
        self.target_digest = Some(digest);
        Ok(())
    }

    fn apply_private_events(&mut self, primitives: &ExecutionPrimitives) -> Result<(), CoreError> {
        let mut events = primitives.private_events.clone();
        events.sort_by(|left, right| {
            left.connection_generation
                .cmp(&right.connection_generation)
                .then_with(|| left.sequence.cmp(&right.sequence))
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        for event in events {
            let digest = private_digest(&event);
            if let Some(existing) = self.consumed_private.get(&event.event_id) {
                if existing != &digest {
                    return Err(CoreError::ConflictingReplay);
                }
                continue;
            }
            if self.consumed_private.len() >= MAX_PRIVATE_IDENTITIES {
                self.off = true;
                return Err(CoreError::CapacityExceeded);
            }
            if self
                .header
                .last_cut_ns
                .is_some_and(|last_cut| event.admission_ns <= last_cut)
            {
                return Err(CoreError::InvalidCut);
            }
            if event.connection_generation < self.connection_generation {
                return Err(CoreError::InvalidGeneration);
            }
            if event.connection_generation > self.connection_generation {
                if self.connection_generation != 0
                    && event.connection_generation != self.connection_generation.saturating_add(1)
                {
                    return Err(CoreError::InvalidGeneration);
                }
                if self.connection_generation != 0 {
                    self.off = true;
                    self.reconcile_required_after_ns = Some(event.admission_ns);
                }
                self.connection_generation = event.connection_generation;
                self.private_sequence = 0;
            }
            if event.sequence <= self.private_sequence {
                return Err(CoreError::ConflictingReplay);
            }
            if event.sequence != self.private_sequence.saturating_add(1) {
                self.off = true;
                self.reconcile_required_after_ns = Some(event.admission_ns);
                self.private_sequence = event.sequence;
                self.consumed_private.insert(event.event_id, digest);
                continue;
            }
            self.private_sequence = event.sequence;
            if event.contract_generation != primitives.cut.generation
                || event.account_id != primitives.account_id
                || event.subaccount_id != primitives.subaccount_id
                || event.reconciliation_generation < self.reconciliation_generation
            {
                return Err(CoreError::InvalidGeneration);
            }
            if event.kind == PrivateEventKind::Gap {
                if event.filled_centis != 0
                    || event.remaining_centis != 0
                    || event.signed_fee_micros != 0
                    || event.authoritative_exposure_centis != self.actual_exposure_centis
                    || event.cumulative_cash_micros != self.cumulative_cash_micros
                    || event.cumulative_fees_micros != self.cumulative_fees_micros
                {
                    return Err(CoreError::ConflictingReplay);
                }
                self.off = true;
                self.reconcile_required_after_ns = Some(event.admission_ns);
            } else if !self.off {
                self.apply_bound_private_event(&event)?;
            }
            self.consumed_private.insert(event.event_id, digest);
        }
        Ok(())
    }

    fn apply_bound_private_event(
        &mut self,
        event: &PrivateEventPrimitive,
    ) -> Result<(), CoreError> {
        let pending = self.pending.clone().ok_or(CoreError::ConflictingReplay)?;
        if event.contract_generation != pending.lifecycle.generation
            || event.account_id != pending.account_id
            || event.subaccount_id != pending.subaccount_id
            || event.intent_id != pending.intent_id
            || event.order_id != pending.order_id
            || event.client_id != pending.client_id
            || event.side != pending.side
            || event.role != pending.role
            || event.requested_centis != pending.requested_centis
            || event.acknowledgement_ns < pending.send_ns
            || event.admission_ns < event.acknowledgement_ns
        {
            return Err(CoreError::ConflictingReplay);
        }
        match event.kind {
            PrivateEventKind::Fill => {
                if event.filled_centis < 0
                    || event.remaining_centis < 0
                    || event.filled_centis + event.remaining_centis != event.requested_centis
                    || event.signed_fee_micros.abs() > 100_000_000
                    || event.fill_price_micros <= 0
                    || !event.truth_complete
                    || event.ambiguous
                    || (pending.tif == TimeInForce::Fok && event.remaining_centis != 0)
                {
                    return Err(CoreError::InvalidNumericDomain);
                }
                let signed_fill = event.side.sign()
                    * if event.role == OrderRole::Acquire {
                        event.filled_centis
                    } else {
                        -event.filled_centis
                    };
                if event.authoritative_exposure_centis
                    != self.actual_exposure_centis.saturating_add(signed_fill)
                {
                    return Err(CoreError::ConflictingReplay);
                }
                if (event.role == OrderRole::Acquire
                    && event.fill_price_micros > pending.limit_price_micros)
                    || (event.role == OrderRole::Reduce
                        && event.fill_price_micros < pending.limit_price_micros)
                {
                    return Err(CoreError::InvalidNumericDomain);
                }
                if event.role == OrderRole::Reduce
                    && (event.filled_centis > self.actual_exposure_centis.abs()
                        || (event.authoritative_exposure_centis != 0
                            && event.authoritative_exposure_centis.signum()
                                != self.actual_exposure_centis.signum()))
                {
                    return Err(CoreError::ConflictingReplay);
                }
                let notional_numerator = event
                    .filled_centis
                    .checked_mul(event.fill_price_micros)
                    .ok_or(CoreError::CapacityExceeded)?;
                if notional_numerator % 100 != 0 {
                    return Err(CoreError::InvalidNumericDomain);
                }
                let notional_micros = notional_numerator / 100;
                let cash_delta = if event.role == OrderRole::Acquire {
                    -notional_micros
                } else {
                    notional_micros
                };
                let maximum_fee = event.filled_centis.saturating_mul(1_000_000) / 100;
                if event.signed_fee_micros < -notional_micros
                    || event.signed_fee_micros > maximum_fee
                    || event.cumulative_cash_micros
                        != self.cumulative_cash_micros.saturating_add(cash_delta)
                    || event.cumulative_fees_micros
                        != self
                            .cumulative_fees_micros
                            .saturating_add(event.signed_fee_micros)
                {
                    return Err(CoreError::ConflictingReplay);
                }
                self.actual_exposure_centis = event.authoritative_exposure_centis;
                self.cumulative_cash_micros = event.cumulative_cash_micros;
                self.cumulative_fees_micros = event.cumulative_fees_micros;
                if event.role == OrderRole::Acquire && event.filled_centis > 0 {
                    self.lifecycle = Some(pending.lifecycle.clone());
                }
                if self.actual_exposure_centis == 0 {
                    self.lifecycle = None;
                    self.flat_ack_ns = Some(event.admission_ns);
                }
                self.open_orders
                    .retain(|order| order.intent_id != pending.intent_id);
                self.record_outcome(&pending, event.filled_centis, false);
                self.consume_pending()?;
            }
            PrivateEventKind::Reject | PrivateEventKind::Cancel => {
                if event.filled_centis != 0
                    || event.remaining_centis != event.requested_centis
                    || event.signed_fee_micros != 0
                    || event.authoritative_exposure_centis != self.actual_exposure_centis
                    || event.cumulative_cash_micros != self.cumulative_cash_micros
                    || event.cumulative_fees_micros != self.cumulative_fees_micros
                    || !event.truth_complete
                    || event.ambiguous
                {
                    return Err(CoreError::InvalidNumericDomain);
                }
                self.record_outcome(&pending, 0, false);
                self.consume_pending()?;
            }
            PrivateEventKind::Timeout => {
                if event.filled_centis != 0
                    || event.remaining_centis != event.requested_centis
                    || event.signed_fee_micros != 0
                    || event.authoritative_exposure_centis != self.actual_exposure_centis
                    || event.cumulative_cash_micros != self.cumulative_cash_micros
                    || event.cumulative_fees_micros != self.cumulative_fees_micros
                    || !event.ambiguous
                {
                    return Err(CoreError::ConflictingReplay);
                }
                self.record_outcome(&pending, 0, true);
                self.off = true;
                self.reconcile_required_after_ns = Some(event.admission_ns);
            }
            PrivateEventKind::Gap => return Err(CoreError::ConflictingReplay),
        }
        Ok(())
    }

    fn record_outcome(&mut self, pending: &PendingIntent, filled: i64, ambiguous: bool) {
        let class = if filled == 0 {
            0
        } else if filled == pending.requested_centis {
            2
        } else {
            1
        };
        let row = self
            .ambiguity_rows
            .entry((pending.role, pending.side, pending.tif, class))
            .or_insert((0, 0));
        row.1 = row.1.saturating_add(1);
        if ambiguous {
            row.0 = row.0.saturating_add(1);
        }
    }

    fn consume_pending(&mut self) -> Result<(), CoreError> {
        let pending = self.pending.take().ok_or(CoreError::ConflictingReplay)?;
        if self.consumed_intents.len() >= MAX_CONSUMED_INTENTS {
            return Err(CoreError::CapacityExceeded);
        }
        if !self.consumed_intents.insert(pending.intent_id) {
            return Err(CoreError::ConflictingReplay);
        }
        Ok(())
    }

    fn apply_snapshot(&mut self, snapshot: &AccountSnapshotPrimitive) -> Result<(), CoreError> {
        if snapshot.account_id != self.account_id.as_deref().unwrap_or_default()
            || snapshot.subaccount_id != self.subaccount_id.as_deref().unwrap_or_default()
            || snapshot.open_orders.len() > MAX_OPEN_ORDERS
        {
            return Err(CoreError::ConflictingReplay);
        }
        let digest: [u8; 32] = Sha256::digest(format!("{snapshot:?}")).into();
        if let Some(existing) = self.snapshot_replay.get(&snapshot.snapshot_id) {
            return if existing == &digest {
                Ok(())
            } else {
                Err(CoreError::ConflictingReplay)
            };
        }
        if self.snapshot_replay.len() >= MAX_PRIVATE_IDENTITIES {
            return Err(CoreError::CapacityExceeded);
        }
        if snapshot.generation < self.reconciliation_generation
            || self
                .last_snapshot_admission_ns
                .is_some_and(|admission| snapshot.admission_ns <= admission)
        {
            return Err(CoreError::InvalidGeneration);
        }
        if snapshot.generation == self.reconciliation_generation
            && self.reconciliation_generation != 0
        {
            return Err(CoreError::InvalidGeneration);
        }
        self.snapshot_replay
            .insert(snapshot.snapshot_id.clone(), digest);
        if let Some(required_after) = self.reconcile_required_after_ns {
            if !snapshot.complete
                || snapshot.admission_ns <= required_after
                || snapshot.generation <= self.reconciliation_generation
            {
                return Ok(());
            }
        }
        if let Some(pending) = &self.pending {
            for order in snapshot
                .open_orders
                .iter()
                .filter(|order| order.intent_id == pending.intent_id)
            {
                if !order_matches_pending(order, pending) {
                    return Err(CoreError::ConflictingReplay);
                }
            }
            if snapshot.admission_ns <= pending.send_ns {
                if snapshot.exposure_centis != self.actual_exposure_centis
                    || snapshot.cumulative_cash_micros != self.cumulative_cash_micros
                    || snapshot.cumulative_fees_micros != self.cumulative_fees_micros
                    || snapshot.lifecycle != self.lifecycle
                    || snapshot.open_orders != self.open_orders
                {
                    return Err(CoreError::ConflictingReplay);
                }
                return Ok(());
            }
            let delta = snapshot.exposure_centis - self.actual_exposure_centis;
            let signed_requested = pending.side.sign()
                * if pending.role == OrderRole::Acquire {
                    pending.requested_centis
                } else {
                    -pending.requested_centis
                };
            if delta != 0
                && (delta.signum() != signed_requested.signum()
                    || delta.abs() > pending.requested_centis)
            {
                return Err(CoreError::ConflictingReplay);
            }
            if delta == 0
                && (snapshot.cumulative_cash_micros != self.cumulative_cash_micros
                    || snapshot.cumulative_fees_micros != self.cumulative_fees_micros)
            {
                return Err(CoreError::ConflictingReplay);
            }
            if delta != 0 {
                let notional_changed =
                    snapshot.cumulative_cash_micros != self.cumulative_cash_micros;
                if !notional_changed {
                    return Err(CoreError::ConflictingReplay);
                }
            }
            if snapshot.exposure_centis == 0 {
                if snapshot.lifecycle.is_some() {
                    return Err(CoreError::ConflictingReplay);
                }
            } else if pending.role == OrderRole::Acquire {
                if snapshot.lifecycle.as_ref() != Some(&pending.lifecycle) {
                    return Err(CoreError::ConflictingReplay);
                }
            } else if snapshot.lifecycle != self.lifecycle {
                return Err(CoreError::ConflictingReplay);
            }
            if snapshot.complete {
                self.consume_pending()?;
            }
        }
        if self.reconcile_required_after_ns.is_some() {
            self.off = false;
            self.reconcile_required_after_ns = None;
        }
        if !snapshot.complete {
            self.off = true;
            return Ok(());
        }
        if snapshot.exposure_centis != 0 && snapshot.lifecycle.is_none() {
            return Err(CoreError::MissingMandatoryTruth);
        }
        self.actual_exposure_centis = snapshot.exposure_centis;
        self.cumulative_cash_micros = snapshot.cumulative_cash_micros;
        self.cumulative_fees_micros = snapshot.cumulative_fees_micros;
        self.lifecycle.clone_from(&snapshot.lifecycle);
        self.open_orders.clone_from(&snapshot.open_orders);
        self.reconciliation_generation = snapshot.generation;
        self.last_snapshot_admission_ns = Some(snapshot.admission_ns);
        if self.actual_exposure_centis == 0 {
            self.lifecycle = None;
            self.flat_ack_ns = Some(snapshot.admission_ns);
        }
        self.off = false;
        Ok(())
    }

    fn build_action_bank(
        &self,
        primitives: &ExecutionPrimitives,
        target: Option<&UpstreamTargetPrimitive>,
        target_exposure: i64,
        effective: i64,
        error: i64,
    ) -> Result<Vec<ActionScore>, CoreError> {
        let mut actions = Vec::new();
        let time_scale_ns = target
            .map_or(50_000_000, |row| row.candidate.lifecycle.horizon_ns)
            .max(1_000_000);
        actions.push(score_action(
            "WAIT".to_owned(),
            ActionKind::Wait,
            None,
            None,
            0,
            0,
            None,
            target_exposure,
            effective,
            &[(0, PROBABILITY_SCALE)],
            0,
            time_scale_ns.min(50_000_000),
            time_scale_ns,
            0.0,
        )?);
        if self.off || !primitives.mandatory_private_valid {
            return Ok(vec![score_action(
                "RECONCILE".to_owned(),
                ActionKind::Reconcile,
                None,
                None,
                0,
                0,
                None,
                target_exposure,
                effective,
                &[(0, PROBABILITY_SCALE)],
                primitives.measured_reconciliation_cost_micros,
                primitives.measured_reconciliation_q90_ns,
                time_scale_ns,
                1.0,
            )?]);
        }
        let lifecycle_replacement = self
            .lifecycle
            .as_ref()
            .is_some_and(|current| target.is_none_or(|row| current != &row.candidate.lifecycle));
        for order in &self.open_orders {
            let delta = open_order_delta(order);
            let improves_convergence =
                (effective - delta - target_exposure).abs() < (effective - target_exposure).abs();
            let replacement_increase = lifecycle_replacement && order.role == OrderRole::Acquire;
            if improves_convergence || replacement_increase {
                actions.push(score_action(
                    format!("CANCEL:{}", order.order_id),
                    ActionKind::Cancel,
                    Some(order.side),
                    Some(order.role),
                    order.remaining_centis,
                    order.limit_price_micros,
                    Some(order.tif),
                    target_exposure,
                    effective,
                    &[(-delta, PROBABILITY_SCALE)],
                    primitives.book.cancel_remainder_per_contract_micros,
                    primitives.book.send_to_ack_q90_ns,
                    time_scale_ns,
                    self.ambiguity_probability(order.role, order.side, order.tif, 0),
                )?);
            }
        }
        if lifecycle_replacement
            && actions.iter().any(|action| {
                action.kind == ActionKind::Cancel && action.role == Some(OrderRole::Acquire)
            })
        {
            actions.retain(|action| {
                action.kind == ActionKind::Cancel && action.role == Some(OrderRole::Acquire)
            });
            return Ok(actions);
        }
        if self.pending.is_some() {
            return Ok(actions);
        }
        if self.actual_exposure_centis != 0 && (target_exposure == 0 || lifecycle_replacement) {
            actions.retain(|action| action.kind != ActionKind::Wait);
            let side = if self.actual_exposure_centis > 0 {
                Side::Yes
            } else {
                Side::No
            };
            self.add_submit_actions(
                &mut actions,
                primitives,
                target_exposure,
                effective,
                side,
                OrderRole::Reduce,
                self.actual_exposure_centis.abs(),
                time_scale_ns,
            )?;
            return Ok(actions);
        }
        if error != 0 {
            let side = if error > 0 { Side::Yes } else { Side::No };
            let role = if self.actual_exposure_centis == 0
                || self.actual_exposure_centis.signum() == error.signum()
            {
                OrderRole::Acquire
            } else {
                OrderRole::Reduce
            };
            if role == OrderRole::Acquire {
                if let Some(flat_ack_ns) = self.flat_ack_ns
                    && (target.is_none_or(|row| row.admission_ns <= flat_ack_ns)
                        || primitives.book.admission_ns <= flat_ack_ns)
                {
                    return Ok(actions);
                }
            }
            self.add_submit_actions(
                &mut actions,
                primitives,
                target_exposure,
                effective,
                side,
                role,
                error.abs(),
                time_scale_ns,
            )?;
        }
        Ok(actions)
    }

    fn add_submit_actions(
        &self,
        actions: &mut Vec<ActionScore>,
        primitives: &ExecutionPrimitives,
        target_exposure: i64,
        effective: i64,
        side: Side,
        role: OrderRole,
        desired_centis: i64,
        time_scale_ns: u64,
    ) -> Result<(), CoreError> {
        let bands = book_bands(&primitives.book, side, role);
        let best_price_micros = bands.first().map_or(0, |band| band.price_micros);
        let moments_by_tif = [
            (
                TimeInForce::Fok,
                primitives.book.fok_fill_moments.as_slice(),
            ),
            (
                TimeInForce::Ioc,
                primitives.book.ioc_fill_moments.as_slice(),
            ),
        ];
        let mut cumulative = 0_i64;
        for band in bands.into_iter().take(MAX_BANDS_PER_SIDE) {
            cumulative = cumulative.saturating_add(band.quantity_centis);
            let quantity = floor_centis(desired_centis.min(cumulative));
            if quantity <= 0 {
                continue;
            }
            for (tif, moments) in moments_by_tif {
                let scaled = scale_fill_moments(moments, quantity)?;
                if scaled.iter().any(|moment| match role {
                    OrderRole::Acquire => moment.conditional_price_micros > band.price_micros,
                    OrderRole::Reduce => moment.conditional_price_micros < band.price_micros,
                }) {
                    return Err(CoreError::InvalidNumericDomain);
                }
                let deltas: Vec<(i64, u64)> = scaled
                    .iter()
                    .map(|moment| {
                        let sign = side.sign() * if role == OrderRole::Acquire { 1 } else { -1 };
                        (sign * moment.filled_centis, moment.probability_millionths)
                    })
                    .collect();
                let expected_cost =
                    expected_submit_cost(&scaled, quantity, best_price_micros, role, primitives)?;
                let ambiguity = scaled
                    .iter()
                    .map(|moment| {
                        let class = if moment.filled_centis == 0 {
                            0
                        } else if moment.filled_centis == quantity {
                            2
                        } else {
                            1
                        };
                        moment.probability_millionths as f64 / PROBABILITY_SCALE as f64
                            * self.ambiguity_probability(role, side, tif, class)
                    })
                    .sum();
                actions.push(score_action(
                    format!(
                        "SUBMIT:{role:?}:{side:?}:{quantity}:{}:{tif:?}",
                        band.price_micros
                    ),
                    ActionKind::Submit,
                    Some(side),
                    Some(role),
                    quantity,
                    band.price_micros,
                    Some(tif),
                    target_exposure,
                    effective,
                    &deltas,
                    expected_cost,
                    primitives.book.send_to_ack_q90_ns + primitives.book.tif_timeout_ns,
                    time_scale_ns,
                    ambiguity,
                )?);
            }
        }
        Ok(())
    }

    fn ambiguity_probability(
        &self,
        role: OrderRole,
        side: Side,
        tif: TimeInForce,
        class: u8,
    ) -> f64 {
        let (ambiguous, total) = self
            .ambiguity_rows
            .get(&(role, side, tif, class))
            .copied()
            .unwrap_or((0, 0));
        (1 + ambiguous) as f64 / (4 + total) as f64
    }

    fn install_pending(
        &mut self,
        selected: &ActionScore,
        target: &UpstreamTargetPrimitive,
        cut: CausalCut,
    ) -> Result<(), CoreError> {
        if self.pending.is_some() {
            return Err(CoreError::ConflictingReplay);
        }
        let side = selected.side.ok_or(CoreError::MissingMandatoryTruth)?;
        let role = selected.role.ok_or(CoreError::MissingMandatoryTruth)?;
        let tif = selected.tif.ok_or(CoreError::MissingMandatoryTruth)?;
        let intent_id = hex_digest(&Sha256::digest(format!(
            "{}:{}:{}:{}:{}:{}:{:?}:{:?}:{}:{}:{:?}",
            self.account_id.as_deref().unwrap_or_default(),
            self.subaccount_id.as_deref().unwrap_or_default(),
            self.action_generation,
            target.target_id,
            target.candidate.lifecycle.lifecycle_id,
            cut.cut_ns,
            role,
            side,
            selected.quantity_centis,
            selected.price_micros,
            tif
        )));
        let order_id = hex_digest(&Sha256::digest(format!("order:{intent_id}")));
        let client_id = hex_digest(&Sha256::digest(format!("client:{intent_id}")));
        self.pending = Some(PendingIntent {
            intent_id,
            order_id,
            client_id,
            account_id: self.account_id.clone().unwrap_or_default(),
            subaccount_id: self.subaccount_id.clone().unwrap_or_default(),
            action_generation: self.action_generation,
            target_id: target.target_id.clone(),
            role,
            side,
            requested_centis: selected.quantity_centis,
            limit_price_micros: selected.price_micros,
            tif,
            decision_ns: cut.cut_ns,
            send_ns: cut.cut_ns,
            lifecycle: target.candidate.lifecycle.clone(),
        });
        Ok(())
    }

    fn reset_generation(&mut self) {
        self.open_orders.clear();
        self.book_version = 0;
        self.book_digest = None;
        self.target_slot_revision = 0;
        self.target_digest = None;
        self.pending = None;
        self.consumed_private.clear();
        self.consumed_intents.clear();
        self.connection_generation = 0;
        self.private_sequence = 0;
        self.off = true;
        self.reconcile_required_after_ns = None;
        self.flat_ack_ns = None;
        self.action_generation = 0;
        self.diagnostics.clear();
        self.ambiguity_rows.clear();
    }
}

pub fn effective_exposure(
    actual: i64,
    open_orders: &[OpenOrderPrimitive],
    pending: Option<&PendingIntent>,
) -> Result<i64, CoreError> {
    if open_orders.len() > MAX_OPEN_ORDERS {
        return Err(CoreError::CapacityExceeded);
    }
    let mut effective = actual;
    let mut pending_represented = false;
    for order in open_orders {
        if let Some(intent) = pending
            && order_matches_pending(order, intent)
        {
            pending_represented = true;
        }
        effective = effective
            .checked_add(open_order_delta(order))
            .ok_or(CoreError::CapacityExceeded)?;
    }
    if let Some(intent) = pending
        && !pending_represented
    {
        let sign = intent.side.sign()
            * if intent.role == OrderRole::Acquire {
                1
            } else {
                -1
            };
        effective = effective
            .checked_add(sign * intent.requested_centis)
            .ok_or(CoreError::CapacityExceeded)?;
    }
    if effective.abs() > 10_000 {
        return Err(CoreError::CapacityExceeded);
    }
    Ok(effective)
}

fn open_order_delta(order: &OpenOrderPrimitive) -> i64 {
    order.side.sign()
        * if order.role == OrderRole::Acquire {
            order.remaining_centis
        } else {
            -order.remaining_centis
        }
}

fn order_matches_pending(order: &OpenOrderPrimitive, pending: &PendingIntent) -> bool {
    order.order_id == pending.order_id
        && order.client_id == pending.client_id
        && order.intent_id == pending.intent_id
        && order.side == pending.side
        && order.role == pending.role
        && order.requested_centis == pending.requested_centis
        && order.limit_price_micros == pending.limit_price_micros
        && order.tif == pending.tif
        && order.target_id == pending.target_id
}

#[allow(clippy::too_many_arguments)]
fn score_action(
    action_id: String,
    kind: ActionKind,
    side: Option<Side>,
    role: Option<OrderRole>,
    quantity_centis: i64,
    price_micros: i64,
    tif: Option<TimeInForce>,
    target: i64,
    effective: i64,
    deltas: &[(i64, u64)],
    expected_cost_micros: i64,
    expected_time_ns: u64,
    time_scale_ns: u64,
    ambiguity: f64,
) -> Result<ActionScore, CoreError> {
    finite(&[ambiguity])?;
    let probability_total = deltas
        .iter()
        .map(|(_, probability)| *probability)
        .sum::<u64>();
    if probability_total != PROBABILITY_SCALE || !(0.0..=1.0).contains(&ambiguity) {
        return Err(CoreError::InvalidNumericDomain);
    }
    let z_scale = 1_i64.max(target.abs()).max(effective.abs()) as f64;
    let exposure_term = deltas
        .iter()
        .map(|(delta, probability)| {
            let branch_error = (target - effective - delta) as f64 / z_scale;
            *probability as f64 / PROBABILITY_SCALE as f64 * branch_error.powi(2)
        })
        .sum::<f64>();
    let cash_scale = 10_000_i64.max(price_micros.abs().saturating_mul(z_scale as i64) / 100);
    let cost_term = 0.25 * expected_cost_micros as f64 / cash_scale as f64;
    let time_term = 0.10 * expected_time_ns as f64 / time_scale_ns.max(1_000_000) as f64;
    let ambiguity_term = 0.50 * ambiguity;
    Ok(ActionScore {
        action_id,
        kind,
        side,
        role,
        quantity_centis,
        price_micros,
        tif,
        exposure_term,
        cost_term,
        time_term,
        ambiguity_term,
        objective: exposure_term + cost_term + time_term + ambiguity_term,
    })
}

fn select_action(mut actions: Vec<ActionScore>) -> Result<ActionScore, CoreError> {
    if actions.is_empty() || actions.len() > 256 {
        return Err(CoreError::CapacityExceeded);
    }
    let minimum = actions
        .iter()
        .map(|action| action.objective)
        .min_by(f64::total_cmp)
        .ok_or(CoreError::CapacityExceeded)?;
    actions.retain(|action| action.objective <= minimum + 1e-12);
    actions.sort_by(|left, right| {
        action_tie_rank(left.kind)
            .cmp(&action_tie_rank(right.kind))
            .then_with(|| left.quantity_centis.cmp(&right.quantity_centis))
            .then_with(|| left.price_micros.cmp(&right.price_micros))
            .then_with(|| left.tif.cmp(&right.tif))
            .then_with(|| left.action_id.cmp(&right.action_id))
    });
    Ok(actions.remove(0))
}

const fn action_tie_rank(kind: ActionKind) -> u8 {
    match kind {
        ActionKind::Reconcile => 0,
        ActionKind::Cancel => 1,
        ActionKind::Submit => 2,
        ActionKind::Wait => 3,
        ActionKind::NoAction => 4,
    }
}

fn validate_target_binding<'a>(
    target: Option<&'a UpstreamTargetPrimitive>,
    book: &ExecutionBookPrimitive,
) -> Result<Option<&'a UpstreamTargetPrimitive>, CoreError> {
    let Some(target) = target else {
        return Ok(None);
    };
    if !(1..=999_999).contains(&target.forecast_revision)
        || !(1..=999_999).contains(&target.book_version)
        || target.slot_revision
            != 1_000_000_u64
                .saturating_mul(target.forecast_revision)
                .saturating_add(target.book_version)
        || target.book_version != book.version
        || target.book_event_id != book.event_id
        || target.market_ticker != book.market_ticker
        || target.rule_digest != book.rule_digest
        || target.operator_limit_digest != book.operator_limit_digest
    {
        return Err(CoreError::ConflictingReplay);
    }
    Ok(Some(target))
}

fn book_bands(book: &ExecutionBookPrimitive, side: Side, role: OrderRole) -> Vec<&PriceBand> {
    let mut bands: Vec<_> = match (side, role) {
        (Side::Yes, OrderRole::Acquire) => &book.yes_asks,
        (Side::Yes, OrderRole::Reduce) => &book.yes_bids,
        (Side::No, OrderRole::Acquire) => &book.no_asks,
        (Side::No, OrderRole::Reduce) => &book.no_bids,
    }
    .iter()
    .collect();
    bands.sort_by(|left, right| {
        let price = match role {
            OrderRole::Acquire => left.price_micros.cmp(&right.price_micros),
            OrderRole::Reduce => right.price_micros.cmp(&left.price_micros),
        };
        price.then_with(|| left.band_id.cmp(&right.band_id))
    });
    bands
}

fn scale_fill_moments(
    moments: &[FillMoment],
    requested: i64,
) -> Result<Vec<FillMoment>, CoreError> {
    if moments.is_empty() || moments.len() > 17 {
        return Err(CoreError::CapacityExceeded);
    }
    let total = moments
        .iter()
        .map(|moment| moment.probability_millionths)
        .sum::<u64>();
    if total != PROBABILITY_SCALE {
        return Err(CoreError::InvalidNumericDomain);
    }
    let maximum = moments
        .iter()
        .map(|moment| moment.filled_centis)
        .max()
        .unwrap_or(0)
        .max(1);
    moments
        .iter()
        .map(|moment| {
            let fee = i128::from(moment.conditional_fee_micros) * i128::from(requested)
                / i128::from(maximum);
            Ok(FillMoment {
                filled_centis: requested.saturating_mul(moment.filled_centis) / maximum,
                probability_millionths: moment.probability_millionths,
                conditional_price_micros: moment.conditional_price_micros,
                conditional_fee_micros: i64::try_from(fee)
                    .map_err(|_| CoreError::CapacityExceeded)?,
            })
        })
        .collect()
}

fn expected_submit_cost(
    moments: &[FillMoment],
    requested: i64,
    best_price: i64,
    role: OrderRole,
    primitives: &ExecutionPrimitives,
) -> Result<i64, CoreError> {
    let mut expected: i128 = 0;
    for moment in moments {
        let price_shortfall = match role {
            OrderRole::Acquire => (moment.conditional_price_micros - best_price).max(0),
            OrderRole::Reduce => (best_price - moment.conditional_price_micros).max(0),
        };
        let filled_cost = moment.conditional_fee_micros
            + moment.filled_centis
                * (price_shortfall
                    + primitives.book.unseen_slippage_per_contract_micros
                    + primitives.book.arrival_cost_per_contract_micros)
                / 100;
        let remainder = requested - moment.filled_centis;
        let branch_cost =
            filled_cost + remainder * primitives.book.cancel_remainder_per_contract_micros / 100;
        expected += i128::from(branch_cost) * i128::from(moment.probability_millionths);
    }
    i64::try_from(expected / i128::from(PROBABILITY_SCALE)).map_err(|_| CoreError::CapacityExceeded)
}

fn floor_centis(quantity: i64) -> i64 {
    quantity.max(0)
}

fn private_digest(event: &PrivateEventPrimitive) -> [u8; 32] {
    Sha256::digest(format!("{event:?}")).into()
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

fn validate_primitives(primitives: &ExecutionPrimitives) -> Result<(), CoreError> {
    primitives.cut.validate()?;
    primitives.cut.admits(primitives.book.admission_ns)?;
    if primitives.book.version == 0
        || primitives.account_id.is_empty()
        || primitives.subaccount_id.is_empty()
        || primitives.book.event_id.is_empty()
        || primitives.book.market_ticker.is_empty()
        || primitives.book.rule_digest == [0; 32]
        || primitives.book.operator_limit_digest == [0; 32]
        || primitives.book.yes_asks.len() > MAX_BANDS_PER_SIDE
        || primitives.book.yes_bids.len() > MAX_BANDS_PER_SIDE
        || primitives.book.no_asks.len() > MAX_BANDS_PER_SIDE
        || primitives.book.no_bids.len() > MAX_BANDS_PER_SIDE
        || primitives.private_events.len() > MAX_PRIVATE_IDENTITIES
        || primitives.measured_reconciliation_cost_micros < 0
        || primitives.book.unseen_slippage_per_contract_micros < 0
        || primitives.book.arrival_cost_per_contract_micros < 0
        || primitives.book.cancel_remainder_per_contract_micros < 0
    {
        return Err(CoreError::CapacityExceeded);
    }
    for band in primitives
        .book
        .yes_asks
        .iter()
        .chain(&primitives.book.yes_bids)
        .chain(&primitives.book.no_asks)
        .chain(&primitives.book.no_bids)
    {
        if band.band_id.is_empty()
            || !(1..1_000_000).contains(&band.price_micros)
            || band.quantity_centis <= 0
        {
            return Err(CoreError::InvalidNumericDomain);
        }
    }
    validate_fill_moments(&primitives.book.fok_fill_moments)?;
    validate_fill_moments(&primitives.book.ioc_fill_moments)?;
    if let Some(target) = &primitives.target {
        primitives.cut.admits(target.admission_ns)?;
        finite(&[target.candidate.probability])?;
        if !(0.0..=1.0).contains(&target.candidate.probability)
            || target.candidate.desired_exposure_centis.abs() > 10_000
            || target.candidate.lifecycle.generation == 0
            || target.candidate.lifecycle.generation > primitives.cut.generation
            || target.target_id.is_empty()
            || target.forecast_event_id.is_empty()
            || target.candidate.candidate_id.is_empty()
            || target.candidate.lifecycle.engine_id.is_empty()
            || target.candidate.lifecycle.lifecycle_id.is_empty()
            || target.candidate.lifecycle.geometry_digest != target.rule_digest
            || target.candidate.lifecycle.horizon_ns == 0
            || target.candidate.lifecycle.birth_ns > primitives.cut.cut_ns
            || target.candidate.lifecycle.expiry_ns
                != target
                    .candidate
                    .lifecycle
                    .birth_ns
                    .saturating_add(target.candidate.lifecycle.horizon_ns)
            || (target.candidate.desired_exposure_centis > 0
                && target.candidate.lifecycle.side != Side::Yes)
            || (target.candidate.desired_exposure_centis < 0
                && target.candidate.lifecycle.side != Side::No)
        {
            return Err(CoreError::InvalidGeneration);
        }
    }
    if let Some(snapshot) = &primitives.snapshot {
        primitives.cut.admits(snapshot.admission_ns)?;
        if snapshot.generation == 0 || snapshot.snapshot_id.is_empty() {
            return Err(CoreError::InvalidGeneration);
        }
        if snapshot.account_id != primitives.account_id
            || snapshot.subaccount_id != primitives.subaccount_id
            || snapshot.lifecycle.as_ref().is_some_and(|lifecycle| {
                lifecycle.generation == 0 || lifecycle.generation > primitives.cut.generation
            })
        {
            return Err(CoreError::ConflictingReplay);
        }
        let mut order_ids = BTreeSet::new();
        let mut client_ids = BTreeSet::new();
        let mut intent_ids = BTreeSet::new();
        for order in &snapshot.open_orders {
            validate_open_order(order)?;
            if !order_ids.insert(order.order_id.as_str())
                || !client_ids.insert(order.client_id.as_str())
                || !intent_ids.insert(order.intent_id.as_str())
            {
                return Err(CoreError::ConflictingReplay);
            }
        }
    }
    for event in &primitives.private_events {
        primitives.cut.admits(event.admission_ns)?;
        if event.acknowledgement_ns > event.admission_ns
            || event.account_id != primitives.account_id
            || event.subaccount_id != primitives.subaccount_id
            || event.contract_generation != primitives.cut.generation
            || event.connection_generation == 0
            || event.sequence == 0
            || event.event_id.is_empty()
            || (event.kind != PrivateEventKind::Gap
                && (event.intent_id.is_empty()
                    || event.order_id.is_empty()
                    || event.client_id.is_empty()))
        {
            return Err(CoreError::InvalidCut);
        }
    }
    Ok(())
}

fn validate_fill_moments(moments: &[FillMoment]) -> Result<(), CoreError> {
    if moments.is_empty() || moments.len() > 17 {
        return Err(CoreError::CapacityExceeded);
    }
    let mut total = 0_u64;
    for moment in moments {
        if moment.filled_centis < 0
            || !(1..1_000_000).contains(&moment.conditional_price_micros)
            || moment.conditional_fee_micros.abs() > 100_000_000
            || (moment.filled_centis == 0 && moment.conditional_fee_micros != 0)
        {
            return Err(CoreError::InvalidNumericDomain);
        }
        total = total
            .checked_add(moment.probability_millionths)
            .ok_or(CoreError::CapacityExceeded)?;
    }
    if total != PROBABILITY_SCALE {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(())
}

fn validate_open_order(order: &OpenOrderPrimitive) -> Result<(), CoreError> {
    if order.order_id.is_empty()
        || order.client_id.is_empty()
        || order.intent_id.is_empty()
        || order.target_id.is_empty()
        || order.remaining_centis <= 0
        || order.requested_centis < order.remaining_centis
        || !(1..1_000_000).contains(&order.limit_price_micros)
    {
        return Err(CoreError::InvalidNumericDomain);
    }
    Ok(())
}
