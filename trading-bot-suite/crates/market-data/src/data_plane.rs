//! Profile-owned bounded ingress and private reconciliation barriers.
//!
//! One [`ProfileDataPlane`] belongs to one bot process. Public lanes are never
//! shared between profiles: replaceable state coalesces, ordered state remains
//! queued until the profile commits a consistent cut, and private truth remains
//! lossless until an authoritative reconciliation supersedes it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use bot_domain::Asset;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::admission::{
    AdmissionError, AdmissionOutcome, AdmittedSource, PayloadDigest, SourceAvailability,
    SourceEnvelope, SourceOwner, payload_digest,
};
use crate::contracts::{DeliverySemantics, Engine, SOURCE_CONTRACTS, SourceContract, TruthPolicy};

pub const MAX_ORDERED_EVENTS_PER_SOURCE: usize = 2_048;
pub const MAX_ORDERED_EVENTS_PER_PROFILE: usize = 4_096;
pub const MAX_PRIVATE_EVENTS: usize = 4_096;
pub const MAX_PUBLIC_PAYLOAD_BYTES: usize = 64 * 1_024;
pub const MAX_RETAINED_PUBLIC_PAYLOAD_BYTES: usize = 8 * 1_024 * 1_024;
pub const MAX_PRIVATE_PAYLOAD_BYTES: usize = 1_024 * 1_024;
pub const MAX_IDENTITY_BYTES: usize = 512;
pub const MAX_ACCOUNT_BYTES: usize = 256;
pub const MAX_OPEN_ORDERS: usize = 64;

pub type SharedPayload = Arc<[u8]>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileIdentity {
    pub engine: Engine,
    pub engine_id: &'static str,
    pub asset: Asset,
}

#[must_use]
pub const fn profile_identity(engine: Engine) -> ProfileIdentity {
    match engine {
        Engine::BtcLatencyRescue => identity(engine, "btc-latency-rescue", Asset::Btc),
        Engine::BtcIncrementalState => identity(engine, "btc-incremental-state", Asset::Btc),
        Engine::BtcDualClock => identity(engine, "btc-dual-clock", Asset::Btc),
        Engine::BtcExecutionOwner => identity(engine, "btc-execution-owner", Asset::Btc),
        Engine::BtcFamilyFusion => identity(engine, "btc-family-fusion", Asset::Btc),
        Engine::BtcOddsCatchup => identity(engine, "btc-odds-catchup", Asset::Btc),
        Engine::BtcReferenceDislocation => {
            identity(engine, "btc-reference-dislocation", Asset::Btc)
        }
        Engine::DogeLeanForecaster => identity(engine, "doge-lean-forecaster", Asset::Doge),
        Engine::DogeAggressiveExtremum => identity(engine, "doge-aggressive-extremum", Asset::Doge),
        Engine::SolCorrectedTransfer => identity(engine, "sol-corrected-transfer", Asset::Sol),
        Engine::SolHybridSlot => identity(engine, "sol-hybrid-slot", Asset::Sol),
        Engine::SolLiquidityGraph => identity(engine, "sol-liquidity-graph", Asset::Sol),
        Engine::SolFlowExhaustion => identity(engine, "sol-flow-exhaustion", Asset::Sol),
        Engine::SolOracleImitation => identity(engine, "sol-oracle-imitation", Asset::Sol),
    }
}

const fn identity(engine: Engine, engine_id: &'static str, asset: Asset) -> ProfileIdentity {
    ProfileIdentity {
        engine,
        engine_id,
        asset,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PublicParent {
    pub contract_id: &'static str,
    pub delivery: DeliverySemantics,
    pub connection_generation: u64,
    pub sequence: u64,
    pub admission_ns: u64,
    pub payload_digest: PayloadDigest,
    pub payload: SharedPayload,
    pub availability: SourceAvailability,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderedPublicEvent {
    pub contract_id: &'static str,
    pub connection_generation: u64,
    pub sequence: u64,
    pub admission_ns: u64,
    pub payload_digest: PayloadDigest,
    pub payload: SharedPayload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateMode {
    Ready,
    Ambiguous,
    OffReconcileRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateReadiness {
    pub mode: PrivateMode,
    pub reason: &'static str,
    pub account_id: Option<String>,
    pub connection_generation: Option<u64>,
    pub last_sequence: Option<u64>,
    pub snapshot_version: Option<u64>,
    pub reconciled_at_ns: Option<u64>,
    pub reconcile_required_after_ns: u64,
    pub account_digest: Option<PayloadDigest>,
    pub retained_events: usize,
}

impl PrivateReadiness {
    #[must_use]
    pub const fn allows_increase(&self) -> bool {
        matches!(self.mode, PrivateMode::Ready)
    }

    #[must_use]
    pub const fn allows_reduction(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsistentEngineCut {
    pub profile: ProfileIdentity,
    pub contract_generation: u64,
    pub target_generation: u64,
    pub cut_ns: u64,
    pub active_conditional_contracts: Vec<&'static str>,
    pub parents: Vec<PublicParent>,
    pub ordered_events: Vec<OrderedPublicEvent>,
    pub mandatory_invalid: Vec<&'static str>,
    pub private: PrivateReadiness,
    pub exposure_increase_allowed: bool,
    pub reduction_allowed: bool,
    pub oldest_mandatory_admission_ns: Option<u64>,
    pub digest: PayloadDigest,
    ordered_commit_counts: BTreeMap<&'static str, usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicAdmission {
    AcceptedLatest,
    AcceptedOrdered,
    RecoveredLatest,
    RecoveredOrdered,
    Duplicate,
    IgnoredStale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateFactKind {
    DefinitiveFullFill,
    PartialFill,
    DefinitiveReject,
    DefinitiveCancel,
    OrderUpdate,
    Settlement,
    TimeoutAmbiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivateClocks {
    pub decision_ns: Option<u64>,
    pub send_ns: Option<u64>,
    pub acknowledgement_ns: u64,
    pub admission_ns: u64,
}

impl PrivateClocks {
    fn validate(self) -> Result<(), PrivateError> {
        if self.acknowledgement_ns > self.admission_ns
            || self
                .send_ns
                .is_some_and(|send| send > self.acknowledgement_ns)
            || matches!((self.decision_ns, self.send_ns), (Some(decision), Some(send)) if decision > send)
            || self
                .decision_ns
                .is_some_and(|decision| decision > self.acknowledgement_ns)
        {
            return Err(PrivateError::ClockOrder);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateEventEnvelope {
    pub contract_id: &'static str,
    pub account_id: String,
    pub connection_generation: u64,
    pub sequence: u64,
    pub identity: String,
    pub clocks: PrivateClocks,
    pub kind: PrivateFactKind,
    pub payload_digest: PayloadDigest,
    pub payload: SharedPayload,
}

#[must_use]
pub fn private_event_envelope_digest(event: &PrivateEventEnvelope) -> PayloadDigest {
    let mut digest = Sha256::new();
    update_bytes(&mut digest, event.contract_id.as_bytes());
    update_bytes(&mut digest, event.account_id.as_bytes());
    digest.update(event.connection_generation.to_be_bytes());
    digest.update(event.sequence.to_be_bytes());
    update_bytes(&mut digest, event.identity.as_bytes());
    update_optional_u64(&mut digest, event.clocks.decision_ns);
    update_optional_u64(&mut digest, event.clocks.send_ns);
    digest.update(event.clocks.acknowledgement_ns.to_be_bytes());
    digest.update([private_fact_kind_tag(event.kind)]);
    update_bytes(&mut digest, &event.payload);
    digest.finalize().into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthoritativePrivateSnapshot {
    pub contract_id: &'static str,
    pub account_id: String,
    pub connection_generation: u64,
    pub last_sequence: u64,
    pub snapshot_version: u64,
    pub admission_ns: u64,
    pub payload_digest: PayloadDigest,
    pub payload: SharedPayload,
    pub complete_sections: BTreeMap<PrivateSnapshotSection, PayloadDigest>,
    pub account_consistent: bool,
    pub open_increasing_order_ids: Vec<String>,
}

#[must_use]
pub fn authoritative_private_snapshot_digest(
    snapshot: &AuthoritativePrivateSnapshot,
) -> PayloadDigest {
    let mut digest = Sha256::new();
    update_bytes(&mut digest, snapshot.contract_id.as_bytes());
    update_bytes(&mut digest, snapshot.account_id.as_bytes());
    digest.update(snapshot.connection_generation.to_be_bytes());
    digest.update(snapshot.last_sequence.to_be_bytes());
    digest.update(snapshot.snapshot_version.to_be_bytes());
    update_bytes(&mut digest, &snapshot.payload);
    for (section, section_digest) in &snapshot.complete_sections {
        digest.update([private_snapshot_section_tag(*section)]);
        digest.update(section_digest);
    }
    digest.update([u8::from(snapshot.account_consistent)]);
    for order_id in &snapshot.open_increasing_order_ids {
        update_bytes(&mut digest, order_id.as_bytes());
    }
    digest.finalize().into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PrivateSnapshotSection {
    Orders,
    Fills,
    Positions,
    Settlements,
}

const PRIVATE_SNAPSHOT_SECTIONS: [PrivateSnapshotSection; 4] = [
    PrivateSnapshotSection::Orders,
    PrivateSnapshotSection::Fills,
    PrivateSnapshotSection::Positions,
    PrivateSnapshotSection::Settlements,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateTruthDisposition {
    Apply,
    RetainUntilReconcile,
    NoChange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateNextAction {
    None,
    RereadTarget,
    ReevaluateSameActionGeneration,
    CancelKnownIncreasesAndReconcile,
    ReconcileAuthoritatively,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivatePermission {
    IncreaseAndReduce,
    ReduceOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateDirective {
    pub truth: PrivateTruthDisposition,
    pub next: PrivateNextAction,
    pub permission: PrivatePermission,
    pub open_increasing_order_ids: Vec<String>,
}

impl PrivateDirective {
    fn ready_event(kind: PrivateFactKind) -> Self {
        Self {
            truth: PrivateTruthDisposition::Apply,
            next: if matches!(kind, PrivateFactKind::PartialFill) {
                PrivateNextAction::ReevaluateSameActionGeneration
            } else {
                PrivateNextAction::RereadTarget
            },
            permission: PrivatePermission::IncreaseAndReduce,
            open_increasing_order_ids: Vec::new(),
        }
    }

    fn blocked(cancel_known_increases: bool) -> Self {
        Self {
            truth: PrivateTruthDisposition::RetainUntilReconcile,
            next: if cancel_known_increases {
                PrivateNextAction::CancelKnownIncreasesAndReconcile
            } else {
                PrivateNextAction::ReconcileAuthoritatively
            },
            permission: PrivatePermission::ReduceOnly,
            open_increasing_order_ids: Vec::new(),
        }
    }

    fn no_op(increase_allowed: bool) -> Self {
        Self {
            truth: PrivateTruthDisposition::NoChange,
            next: PrivateNextAction::None,
            permission: if increase_allowed {
                PrivatePermission::IncreaseAndReduce
            } else {
                PrivatePermission::ReduceOnly
            },
            open_increasing_order_ids: Vec::new(),
        }
    }

    #[must_use]
    pub const fn applies_truth(&self) -> bool {
        matches!(self.truth, PrivateTruthDisposition::Apply)
    }

    #[must_use]
    pub const fn rereads_target(&self) -> bool {
        matches!(self.next, PrivateNextAction::RereadTarget)
    }

    #[must_use]
    pub const fn reevaluates_same_action_generation(&self) -> bool {
        matches!(self.next, PrivateNextAction::ReevaluateSameActionGeneration)
    }

    #[must_use]
    pub const fn cancels_known_increases(&self) -> bool {
        matches!(
            self.next,
            PrivateNextAction::CancelKnownIncreasesAndReconcile
        )
    }

    #[must_use]
    pub const fn requires_authoritative_reconcile(&self) -> bool {
        matches!(
            self.next,
            PrivateNextAction::CancelKnownIncreasesAndReconcile
                | PrivateNextAction::ReconcileAuthoritatively
        )
    }

    #[must_use]
    pub const fn allows_increase(&self) -> bool {
        matches!(self.permission, PrivatePermission::IncreaseAndReduce)
    }

    #[must_use]
    pub const fn allows_reduction(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrivateAdmission {
    Accepted(PrivateDirective),
    Duplicate(PrivateDirective),
    IgnoredStale(PrivateDirective),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PrivateError {
    #[error("private account or event identity is empty, or its generation/sequence is zero")]
    InvalidIdentity,
    #[error("private decision/send/acknowledgement/admission clocks are out of order")]
    ClockOrder,
    #[error("private payload digest does not match the retained payload")]
    DigestMismatch,
    #[error("private event identity was replayed with contradictory bytes")]
    ConflictingReplay,
    #[error("private connection generation skipped or regressed")]
    InvalidGeneration,
    #[error("private event queue overflowed at capacity {0}")]
    Overflow(usize),
    #[error("authoritative reconciliation is incomplete or account-inconsistent")]
    IncompleteSnapshot,
    #[error("authoritative reconciliation is not strictly newer than the blocking event")]
    StaleSnapshot,
    #[error("authoritative reconciliation version regressed or contradicted retained bytes")]
    SnapshotVersion,
    #[error("authoritative reconciliation belongs to another account")]
    AccountMismatch,
}

#[derive(Debug, Error)]
pub enum DataPlaneError {
    #[error("source contract {0} is not owned by this profile")]
    UnknownSource(&'static str),
    #[error("source contract {0} is private and cannot enter the public plane")]
    PrivateSource(&'static str),
    #[error("source contract {0} is public and cannot enter private reconciliation")]
    PublicSource(&'static str),
    #[error("source {contract_id} admission failed: {source}")]
    Admission {
        contract_id: &'static str,
        #[source]
        source: AdmissionError,
    },
    #[error("ordered source {contract_id} overflowed at capacity {capacity}")]
    PublicOverflow {
        contract_id: &'static str,
        capacity: usize,
    },
    #[error("source {contract_id} payload is {actual} bytes, above {capacity}")]
    PayloadTooLarge {
        contract_id: &'static str,
        actual: usize,
        capacity: usize,
    },
    #[error("source {contract_id} identity exceeds the bounded ingress length")]
    IdentityTooLong { contract_id: &'static str },
    #[error("profile public payload retention exceeded {capacity} bytes")]
    PublicBytesOverflow { capacity: usize },
    #[error("profile ordered-event retention exceeded {capacity} events")]
    PublicEventTotalOverflow { capacity: usize },
    #[error("source {contract_id} requires an exact-next-generation recovery snapshot")]
    RecoverySnapshotRequired { contract_id: &'static str },
    #[error("private reconciliation failed: {0}")]
    Private(#[from] PrivateError),
    #[error("cut is not strictly newer, precedes an admitted parent, or precedes rollover")]
    InvalidCut,
    #[error("prepared cut changed before it could be committed")]
    CutChanged,
    #[error("contract generation must advance exactly once at a strictly newer cut")]
    InvalidContractGeneration,
}

#[derive(Debug, Clone)]
struct QueuedPublicEvent {
    admitted: AdmittedSource<SharedPayload>,
}

#[derive(Debug)]
enum PublicStorage {
    Latest,
    Ordered {
        capacity: usize,
        queue: VecDeque<QueuedPublicEvent>,
    },
}

#[derive(Debug)]
struct PublicLane {
    contract: &'static SourceContract,
    owner: SourceOwner<SharedPayload>,
    storage: PublicStorage,
    recovery_generation: Option<u64>,
}

impl PublicLane {
    fn new(
        contract: &'static SourceContract,
        ordered_capacity: usize,
    ) -> Result<Self, AdmissionError> {
        let storage = match contract.delivery {
            DeliverySemantics::LatestValue => PublicStorage::Latest,
            DeliverySemantics::OrderedEvents => PublicStorage::Ordered {
                capacity: ordered_capacity,
                queue: VecDeque::with_capacity(ordered_capacity),
            },
            DeliverySemantics::LosslessPrivate => unreachable!("private lane is separated"),
        };
        Ok(Self {
            contract,
            owner: SourceOwner::with_replay_capacity(contract.id, 1)?,
            storage,
            recovery_generation: None,
        })
    }

    fn admit(
        &mut self,
        envelope: SourceEnvelope<SharedPayload>,
    ) -> Result<PublicAdmission, DataPlaneError> {
        let recovering = self.recovery_generation.is_some();
        if let Some(expected) = self.recovery_generation {
            if envelope.connection_generation != expected || !envelope.snapshot || envelope.gap {
                return Err(DataPlaneError::RecoverySnapshotRequired {
                    contract_id: self.contract.id,
                });
            }
            let mut replacement =
                SourceOwner::with_replay_capacity(self.contract.id, 1).map_err(|source| {
                    DataPlaneError::Admission {
                        contract_id: self.contract.id,
                        source,
                    }
                })?;
            let outcome =
                replacement
                    .admit(envelope)
                    .map_err(|source| DataPlaneError::Admission {
                        contract_id: self.contract.id,
                        source,
                    })?;
            self.owner = replacement;
            self.recovery_generation = None;
            self.storage.clear_ordered();
            return self.retain(outcome, true);
        }

        let outcome = match self.owner.admit(envelope) {
            Ok(outcome) => outcome,
            Err(source) => {
                if matches!(
                    source,
                    AdmissionError::SequenceGap
                        | AdmissionError::ConflictingVersion
                        | AdmissionError::InvalidGeneration
                ) && !self.owner.generation_valid()
                {
                    self.invalidate();
                }
                return Err(DataPlaneError::Admission {
                    contract_id: self.contract.id,
                    source,
                });
            }
        };
        self.retain(outcome, recovering)
    }

    fn retain(
        &mut self,
        outcome: AdmissionOutcome<SharedPayload>,
        recovered: bool,
    ) -> Result<PublicAdmission, DataPlaneError> {
        match outcome {
            AdmissionOutcome::Accepted(admitted) => match &mut self.storage {
                PublicStorage::Latest => Ok(if recovered {
                    PublicAdmission::RecoveredLatest
                } else {
                    PublicAdmission::AcceptedLatest
                }),
                PublicStorage::Ordered { capacity, queue } => {
                    if queue.len() >= *capacity {
                        let capacity = *capacity;
                        self.invalidate();
                        return Err(DataPlaneError::PublicOverflow {
                            contract_id: self.contract.id,
                            capacity,
                        });
                    }
                    queue.push_back(QueuedPublicEvent { admitted });
                    Ok(if recovered {
                        PublicAdmission::RecoveredOrdered
                    } else {
                        PublicAdmission::AcceptedOrdered
                    })
                }
            },
            AdmissionOutcome::Duplicate(_) => Ok(PublicAdmission::Duplicate),
            AdmissionOutcome::IgnoredStale => Ok(PublicAdmission::IgnoredStale),
        }
    }

    fn invalidate(&mut self) {
        let active = self.owner.active_generation().unwrap_or(0);
        self.recovery_generation = Some(active.saturating_add(1).max(1));
        self.storage.clear_ordered();
    }
}

impl PublicStorage {
    fn clear_ordered(&mut self) {
        if let Self::Ordered { queue, .. } = self {
            queue.clear();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RetainedPrivateEvent {
    generation: u64,
    sequence: u64,
    identity: Arc<str>,
    admission_ns: u64,
    payload_digest: PayloadDigest,
    kind: PrivateFactKind,
}

#[derive(Debug)]
struct PrivateTruthOwner {
    contract: &'static SourceContract,
    capacity: usize,
    events: VecDeque<RetainedPrivateEvent>,
    replay: BTreeMap<(u64, u64), RetainedPrivateEvent>,
    account_id: Option<String>,
    active_generation: Option<u64>,
    last_sequence: Option<u64>,
    mode: PrivateMode,
    reason: &'static str,
    reconcile_required_after_ns: u64,
    snapshot_version: Option<u64>,
    snapshot_digest: Option<PayloadDigest>,
    reconciled_at_ns: Option<u64>,
    account_digest: Option<PayloadDigest>,
}

impl PrivateTruthOwner {
    fn new(contract: &'static SourceContract, capacity: usize) -> Self {
        Self {
            contract,
            capacity,
            events: VecDeque::with_capacity(capacity),
            replay: BTreeMap::new(),
            account_id: None,
            active_generation: None,
            last_sequence: None,
            mode: PrivateMode::OffReconcileRequired,
            reason: "restart requires authoritative reconciliation",
            reconcile_required_after_ns: 0,
            snapshot_version: None,
            snapshot_digest: None,
            reconciled_at_ns: None,
            account_digest: None,
        }
    }

    fn admit_event(
        &mut self,
        event: PrivateEventEnvelope,
    ) -> Result<PrivateAdmission, PrivateError> {
        self.validate_event(&event)?;
        let replay_key = (event.connection_generation, event.sequence);
        if let Some(existing) = self.replay.get(&replay_key) {
            if existing.identity.as_ref() == event.identity.as_str()
                && existing.payload_digest == event.payload_digest
                && existing.kind == event.kind
            {
                return Ok(PrivateAdmission::Duplicate(PrivateDirective::no_op(
                    matches!(self.mode, PrivateMode::Ready),
                )));
            }
            self.require_reconcile(
                event.clocks.admission_ns,
                "contradictory private replay",
                PrivateMode::OffReconcileRequired,
            );
            return Err(PrivateError::ConflictingReplay);
        }
        if self.events.len() >= self.capacity {
            self.require_reconcile(
                event.clocks.admission_ns,
                "private queue overflow",
                PrivateMode::OffReconcileRequired,
            );
            return Err(PrivateError::Overflow(self.capacity));
        }

        let mut sequence_gap = false;
        match self.active_generation {
            None => {
                self.active_generation = Some(event.connection_generation);
                self.last_sequence = None;
            }
            Some(active) if event.connection_generation < active => {
                return Ok(PrivateAdmission::IgnoredStale(PrivateDirective::no_op(
                    matches!(self.mode, PrivateMode::Ready),
                )));
            }
            Some(active) if event.connection_generation > active => {
                if event.connection_generation != active.saturating_add(1) {
                    self.require_reconcile(
                        event.clocks.admission_ns,
                        "private connection generation skipped",
                        PrivateMode::OffReconcileRequired,
                    );
                    return Err(PrivateError::InvalidGeneration);
                }
                self.active_generation = Some(event.connection_generation);
                self.last_sequence = None;
                self.require_reconcile(
                    event.clocks.admission_ns,
                    "private connection changed",
                    PrivateMode::OffReconcileRequired,
                );
            }
            Some(_) => {}
        }
        if let Some(last) = self.last_sequence {
            if event.sequence < last {
                return Ok(PrivateAdmission::IgnoredStale(PrivateDirective::no_op(
                    matches!(self.mode, PrivateMode::Ready),
                )));
            }
            if event.sequence != last.saturating_add(1) {
                sequence_gap = true;
                self.require_reconcile(
                    event.clocks.admission_ns,
                    "private sequence gap",
                    PrivateMode::OffReconcileRequired,
                );
            }
        }

        let retained = RetainedPrivateEvent {
            generation: event.connection_generation,
            sequence: event.sequence,
            identity: Arc::from(event.identity),
            admission_ns: event.clocks.admission_ns,
            payload_digest: event.payload_digest,
            kind: event.kind,
        };
        self.last_sequence = Some(retained.sequence);
        self.replay.insert(replay_key, retained.clone());
        self.events.push_back(retained);

        if event.kind == PrivateFactKind::TimeoutAmbiguous {
            self.require_reconcile(
                event.clocks.admission_ns,
                "private mutation response is ambiguous",
                PrivateMode::Ambiguous,
            );
        }
        let directive = if sequence_gap || !matches!(self.mode, PrivateMode::Ready) {
            self.current_directive()
        } else {
            PrivateDirective::ready_event(event.kind)
        };
        Ok(PrivateAdmission::Accepted(directive))
    }

    fn reconcile(
        &mut self,
        snapshot: AuthoritativePrivateSnapshot,
    ) -> Result<PrivateDirective, PrivateError> {
        self.validate_snapshot(&snapshot)?;
        if let Some(account) = &self.account_id {
            if account != &snapshot.account_id {
                return Err(PrivateError::AccountMismatch);
            }
        }
        if snapshot.admission_ns <= self.reconcile_required_after_ns {
            return Err(PrivateError::StaleSnapshot);
        }
        if let Some(version) = self.snapshot_version {
            if snapshot.snapshot_version < version {
                return Err(PrivateError::SnapshotVersion);
            }
            if snapshot.snapshot_version == version {
                if self.snapshot_digest == Some(snapshot.payload_digest) {
                    return Ok(PrivateDirective::no_op(matches!(
                        self.mode,
                        PrivateMode::Ready
                    )));
                }
                self.require_reconcile(
                    snapshot.admission_ns,
                    "contradictory private snapshot",
                    PrivateMode::OffReconcileRequired,
                );
                return Err(PrivateError::SnapshotVersion);
            }
        }
        if self
            .active_generation
            .is_some_and(|generation| snapshot.connection_generation < generation)
        {
            return Err(PrivateError::InvalidGeneration);
        }

        self.account_id = Some(snapshot.account_id);
        self.active_generation = Some(snapshot.connection_generation);
        self.last_sequence = Some(snapshot.last_sequence);
        self.snapshot_version = Some(snapshot.snapshot_version);
        self.snapshot_digest = Some(snapshot.payload_digest);
        self.reconciled_at_ns = Some(snapshot.admission_ns);
        self.account_digest = Some(snapshot.payload_digest);
        self.events.clear();
        self.replay.clear();

        if !snapshot.open_increasing_order_ids.is_empty() {
            self.require_reconcile(
                snapshot.admission_ns,
                "reconciliation found open increasing orders",
                PrivateMode::OffReconcileRequired,
            );
            let mut directive = PrivateDirective::blocked(true);
            directive.open_increasing_order_ids = snapshot.open_increasing_order_ids;
            return Ok(directive);
        }
        self.mode = PrivateMode::Ready;
        self.reason = "authoritative private snapshot is current";
        self.reconcile_required_after_ns = snapshot.admission_ns.saturating_sub(1);
        Ok(PrivateDirective {
            truth: PrivateTruthDisposition::Apply,
            next: PrivateNextAction::RereadTarget,
            permission: PrivatePermission::IncreaseAndReduce,
            open_increasing_order_ids: Vec::new(),
        })
    }

    fn mark_restart(&mut self, at_ns: u64) -> PrivateDirective {
        self.require_reconcile(
            at_ns,
            "restart requires authoritative reconciliation",
            PrivateMode::OffReconcileRequired,
        );
        PrivateDirective::blocked(true)
    }

    fn readiness(&self) -> PrivateReadiness {
        PrivateReadiness {
            mode: self.mode,
            reason: self.reason,
            account_id: self.account_id.clone(),
            connection_generation: self.active_generation,
            last_sequence: self.last_sequence,
            snapshot_version: self.snapshot_version,
            reconciled_at_ns: self.reconciled_at_ns,
            reconcile_required_after_ns: self.reconcile_required_after_ns,
            account_digest: self.account_digest,
            retained_events: self.events.len(),
        }
    }

    fn current_directive(&self) -> PrivateDirective {
        if matches!(self.mode, PrivateMode::Ready) {
            PrivateDirective::ready_event(PrivateFactKind::OrderUpdate)
        } else {
            PrivateDirective::blocked(true)
        }
    }

    fn require_reconcile(&mut self, at_ns: u64, reason: &'static str, mode: PrivateMode) {
        self.mode = mode;
        self.reason = reason;
        self.reconcile_required_after_ns = self.reconcile_required_after_ns.max(at_ns);
    }

    fn validate_event(&self, event: &PrivateEventEnvelope) -> Result<(), PrivateError> {
        if event.contract_id != self.contract.id
            || event.account_id.is_empty()
            || event.identity.is_empty()
            || event.connection_generation == 0
            || event.sequence == 0
        {
            return Err(PrivateError::InvalidIdentity);
        }
        if event.account_id.len() > MAX_ACCOUNT_BYTES
            || event.identity.len() > MAX_IDENTITY_BYTES
            || event.payload.len() > MAX_PRIVATE_PAYLOAD_BYTES
        {
            return Err(PrivateError::InvalidIdentity);
        }
        if self
            .account_id
            .as_ref()
            .is_some_and(|account| account != &event.account_id)
        {
            return Err(PrivateError::AccountMismatch);
        }
        event.clocks.validate()?;
        if private_event_envelope_digest(event) != event.payload_digest {
            return Err(PrivateError::DigestMismatch);
        }
        Ok(())
    }

    fn validate_snapshot(
        &self,
        snapshot: &AuthoritativePrivateSnapshot,
    ) -> Result<(), PrivateError> {
        if snapshot.contract_id != self.contract.id
            || snapshot.account_id.is_empty()
            || snapshot.connection_generation == 0
            || snapshot.snapshot_version == 0
        {
            return Err(PrivateError::InvalidIdentity);
        }
        if snapshot.account_id.len() > MAX_ACCOUNT_BYTES
            || snapshot.payload.len() > MAX_PRIVATE_PAYLOAD_BYTES
            || snapshot.open_increasing_order_ids.len() > MAX_OPEN_ORDERS
            || snapshot
                .open_increasing_order_ids
                .iter()
                .any(|identity| identity.len() > MAX_IDENTITY_BYTES)
        {
            return Err(PrivateError::InvalidIdentity);
        }
        if authoritative_private_snapshot_digest(snapshot) != snapshot.payload_digest {
            return Err(PrivateError::DigestMismatch);
        }
        if snapshot.complete_sections.len() != PRIVATE_SNAPSHOT_SECTIONS.len()
            || PRIVATE_SNAPSHOT_SECTIONS
                .iter()
                .any(|section| !snapshot.complete_sections.contains_key(section))
            || snapshot
                .complete_sections
                .values()
                .any(|section_digest| *section_digest == [0; 32])
            || !is_strictly_sorted_unique(&snapshot.open_increasing_order_ids)
            || !snapshot.account_consistent
        {
            return Err(PrivateError::IncompleteSnapshot);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct ProfileDataPlane {
    profile: ProfileIdentity,
    public: BTreeMap<&'static str, PublicLane>,
    private: PrivateTruthOwner,
    active_conditionals: BTreeSet<&'static str>,
    contract_generation: u64,
    contract_generation_started_ns: u64,
    target_generation: u64,
    last_cut_ns: Option<u64>,
    latest_cut: Option<ConsistentEngineCut>,
}

fn contract_is_required(
    contract: &SourceContract,
    active_conditionals: &BTreeSet<&'static str>,
) -> bool {
    match contract.truth {
        TruthPolicy::Mandatory => true,
        TruthPolicy::ConditionalMandatory => active_conditionals.contains(contract.id),
        TruthPolicy::Optional { .. } => false,
    }
}

impl ProfileDataPlane {
    pub fn new(engine: Engine) -> Result<Self, DataPlaneError> {
        let active_conditionals = SOURCE_CONTRACTS
            .iter()
            .filter(|contract| {
                contract.consumers.contains(&engine)
                    && contract.truth == TruthPolicy::ConditionalMandatory
            })
            .map(|contract| contract.id);
        Self::with_capacities_and_conditionals(
            engine,
            MAX_ORDERED_EVENTS_PER_SOURCE,
            MAX_PRIVATE_EVENTS,
            active_conditionals,
        )
    }

    /// Construct a profile data plane whose conditional-mandatory contracts
    /// exactly match the source capabilities configured for this process.
    /// Unconditional contracts remain required and optional contracts retain
    /// their normal decay semantics.
    pub fn with_active_conditionals(
        engine: Engine,
        active_conditionals: impl IntoIterator<Item = &'static str>,
    ) -> Result<Self, DataPlaneError> {
        Self::with_capacities_and_conditionals(
            engine,
            MAX_ORDERED_EVENTS_PER_SOURCE,
            MAX_PRIVATE_EVENTS,
            active_conditionals,
        )
    }

    pub fn with_capacities(
        engine: Engine,
        ordered_capacity: usize,
        private_capacity: usize,
    ) -> Result<Self, DataPlaneError> {
        let active_conditionals = SOURCE_CONTRACTS
            .iter()
            .filter(|contract| {
                contract.consumers.contains(&engine)
                    && contract.truth == TruthPolicy::ConditionalMandatory
            })
            .map(|contract| contract.id);
        Self::with_capacities_and_conditionals(
            engine,
            ordered_capacity,
            private_capacity,
            active_conditionals,
        )
    }

    fn with_capacities_and_conditionals(
        engine: Engine,
        ordered_capacity: usize,
        private_capacity: usize,
        active_conditionals: impl IntoIterator<Item = &'static str>,
    ) -> Result<Self, DataPlaneError> {
        let ordered_capacity = ordered_capacity.clamp(1, MAX_ORDERED_EVENTS_PER_SOURCE);
        let private_capacity = private_capacity.clamp(1, MAX_PRIVATE_EVENTS);
        let profile = profile_identity(engine);
        let active_conditionals = active_conditionals.into_iter().collect::<BTreeSet<_>>();
        if active_conditionals.iter().any(|contract_id| {
            !SOURCE_CONTRACTS.iter().any(|contract| {
                contract.id == *contract_id
                    && contract.consumers.contains(&engine)
                    && contract.truth == TruthPolicy::ConditionalMandatory
            })
        }) {
            return Err(DataPlaneError::UnknownSource("conditional capability"));
        }
        let mut public = BTreeMap::new();
        let mut private_contract = None;
        for contract in SOURCE_CONTRACTS
            .iter()
            .filter(|contract| contract.consumers.contains(&engine))
        {
            if contract.delivery == DeliverySemantics::LosslessPrivate {
                if private_contract.replace(contract).is_some() {
                    return Err(DataPlaneError::PrivateSource(contract.id));
                }
            } else {
                let lane = PublicLane::new(contract, ordered_capacity).map_err(|source| {
                    DataPlaneError::Admission {
                        contract_id: contract.id,
                        source,
                    }
                })?;
                public.insert(contract.id, lane);
            }
        }
        let private_contract = private_contract.ok_or(DataPlaneError::UnknownSource("private"))?;
        Ok(Self {
            profile,
            public,
            private: PrivateTruthOwner::new(private_contract, private_capacity),
            active_conditionals,
            contract_generation: 1,
            contract_generation_started_ns: 0,
            target_generation: 0,
            last_cut_ns: None,
            latest_cut: None,
        })
    }

    #[must_use]
    pub const fn profile(&self) -> ProfileIdentity {
        self.profile
    }

    #[must_use]
    pub fn expected_contract_ids(&self) -> Vec<&'static str> {
        let mut ids: Vec<_> = self.public.keys().copied().collect();
        ids.push(self.private.contract.id);
        ids.sort_unstable();
        ids
    }

    #[must_use]
    pub fn active_conditional_contract_ids(&self) -> Vec<&'static str> {
        self.active_conditionals.iter().copied().collect()
    }

    pub fn admit_public(
        &mut self,
        envelope: SourceEnvelope<SharedPayload>,
    ) -> Result<PublicAdmission, DataPlaneError> {
        if envelope.contract_id == self.private.contract.id {
            return Err(DataPlaneError::PrivateSource(envelope.contract_id));
        }
        let contract_id = envelope.contract_id;
        if envelope.payload.len() > MAX_PUBLIC_PAYLOAD_BYTES {
            return Err(DataPlaneError::PayloadTooLarge {
                contract_id,
                actual: envelope.payload.len(),
                capacity: MAX_PUBLIC_PAYLOAD_BYTES,
            });
        }
        if envelope.instrument_id.len() > MAX_IDENTITY_BYTES {
            return Err(DataPlaneError::IdentityTooLong { contract_id });
        }
        let admission = self
            .public
            .get_mut(contract_id)
            .ok_or(DataPlaneError::UnknownSource(contract_id))?
            .admit(envelope)?;
        if self.retained_ordered_events() > MAX_ORDERED_EVENTS_PER_PROFILE {
            self.public
                .get_mut(contract_id)
                .expect("admitted profile contract remains present")
                .invalidate();
            return Err(DataPlaneError::PublicEventTotalOverflow {
                capacity: MAX_ORDERED_EVENTS_PER_PROFILE,
            });
        }
        if self.retained_public_payload_bytes() > MAX_RETAINED_PUBLIC_PAYLOAD_BYTES {
            self.public
                .get_mut(contract_id)
                .expect("admitted profile contract remains present")
                .invalidate();
            return Err(DataPlaneError::PublicBytesOverflow {
                capacity: MAX_RETAINED_PUBLIC_PAYLOAD_BYTES,
            });
        }
        Ok(admission)
    }

    /// Invalidate one public lane when its owning transport reports stale,
    /// degraded, faulted, or otherwise unusable truth. The next accepted
    /// value must be an exact-next-connection-generation recovery snapshot;
    /// an old parent can therefore never remain eligible merely because a
    /// contract has no wall-clock hard-age limit.
    pub fn invalidate_public(&mut self, contract_id: &'static str) -> Result<(), DataPlaneError> {
        if contract_id == self.private.contract.id {
            return Err(DataPlaneError::PrivateSource(contract_id));
        }
        self.public
            .get_mut(contract_id)
            .ok_or(DataPlaneError::UnknownSource(contract_id))?
            .invalidate();
        Ok(())
    }

    pub fn admit_private(
        &mut self,
        event: PrivateEventEnvelope,
    ) -> Result<PrivateAdmission, DataPlaneError> {
        if event.contract_id != self.private.contract.id {
            return if self.public.contains_key(event.contract_id) {
                Err(DataPlaneError::PublicSource(event.contract_id))
            } else {
                Err(DataPlaneError::UnknownSource(event.contract_id))
            };
        }
        self.private.admit_event(event).map_err(Into::into)
    }

    pub fn reconcile_private(
        &mut self,
        snapshot: AuthoritativePrivateSnapshot,
    ) -> Result<PrivateDirective, DataPlaneError> {
        if snapshot.contract_id != self.private.contract.id {
            return if self.public.contains_key(snapshot.contract_id) {
                Err(DataPlaneError::PublicSource(snapshot.contract_id))
            } else {
                Err(DataPlaneError::UnknownSource(snapshot.contract_id))
            };
        }
        self.private.reconcile(snapshot).map_err(Into::into)
    }

    #[must_use]
    pub fn private_readiness(&self) -> PrivateReadiness {
        self.private.readiness()
    }

    pub fn mark_restart(&mut self, at_ns: u64) -> PrivateDirective {
        self.private.mark_restart(at_ns)
    }

    pub fn prepare_cut(&self, cut_ns: u64) -> Result<ConsistentEngineCut, DataPlaneError> {
        if cut_ns < self.contract_generation_started_ns
            || self.last_cut_ns.is_some_and(|last| cut_ns <= last)
        {
            return Err(DataPlaneError::InvalidCut);
        }
        let mut parents = Vec::new();
        let mut ordered_events = Vec::new();
        let mut ordered_commit_counts = BTreeMap::new();
        let mut mandatory_invalid = Vec::new();
        let mut oldest_mandatory_admission_ns = None;

        for (contract_id, lane) in &self.public {
            let availability = lane.owner.availability(cut_ns);
            let latest = lane.owner.latest();
            if let Some(admitted) = latest {
                if admitted.first_clocks.local_admission_ns > cut_ns {
                    return Err(DataPlaneError::InvalidCut);
                }
                parents.push(PublicParent {
                    contract_id,
                    delivery: lane.contract.delivery,
                    connection_generation: admitted.connection_generation,
                    sequence: admitted.sequence,
                    admission_ns: admitted.first_clocks.local_admission_ns,
                    payload_digest: admitted.payload_digest,
                    payload: admitted.payload.clone(),
                    availability,
                });
                if contract_is_required(lane.contract, &self.active_conditionals)
                    && availability.eligible
                {
                    oldest_mandatory_admission_ns = Some(
                        oldest_mandatory_admission_ns
                            .map_or(admitted.first_clocks.local_admission_ns, |oldest: u64| {
                                oldest.min(admitted.first_clocks.local_admission_ns)
                            }),
                    );
                }
            }
            if contract_is_required(lane.contract, &self.active_conditionals)
                && (latest.is_none()
                    || !availability.eligible
                    || lane.recovery_generation.is_some())
            {
                mandatory_invalid.push(*contract_id);
            }
            if let PublicStorage::Ordered { queue, .. } = &lane.storage {
                let mut count = 0;
                for retained in queue {
                    if retained.admitted.first_clocks.local_admission_ns > cut_ns {
                        break;
                    }
                    count += 1;
                    ordered_events.push(OrderedPublicEvent {
                        contract_id,
                        connection_generation: retained.admitted.connection_generation,
                        sequence: retained.admitted.sequence,
                        admission_ns: retained.admitted.first_clocks.local_admission_ns,
                        payload_digest: retained.admitted.payload_digest,
                        payload: retained.admitted.payload.clone(),
                    });
                }
                ordered_commit_counts.insert(*contract_id, count);
            }
        }
        mandatory_invalid.sort_unstable();
        ordered_events.sort_by(|left, right| {
            left.admission_ns
                .cmp(&right.admission_ns)
                .then_with(|| left.contract_id.cmp(right.contract_id))
                .then_with(|| left.connection_generation.cmp(&right.connection_generation))
                .then_with(|| left.sequence.cmp(&right.sequence))
        });
        let private = self.private.readiness();
        let exposure_increase_allowed = mandatory_invalid.is_empty() && private.allows_increase();
        let target_generation = self.target_generation.saturating_add(1);
        let digest = cut_digest(
            self.profile,
            self.contract_generation,
            target_generation,
            cut_ns,
            &self.active_conditional_contract_ids(),
            &parents,
            &ordered_events,
            &mandatory_invalid,
            &private,
        );
        Ok(ConsistentEngineCut {
            profile: self.profile,
            contract_generation: self.contract_generation,
            target_generation,
            cut_ns,
            active_conditional_contracts: self.active_conditional_contract_ids(),
            parents,
            ordered_events,
            mandatory_invalid,
            private,
            exposure_increase_allowed,
            reduction_allowed: true,
            oldest_mandatory_admission_ns,
            digest,
            ordered_commit_counts,
        })
    }

    pub fn commit_cut(&mut self, cut: ConsistentEngineCut) -> Result<(), DataPlaneError> {
        let current = self.prepare_cut(cut.cut_ns)?;
        if current.profile != cut.profile
            || current.contract_generation != cut.contract_generation
            || current.target_generation != cut.target_generation
            || current.digest != cut.digest
            || current.ordered_commit_counts != cut.ordered_commit_counts
        {
            return Err(DataPlaneError::CutChanged);
        }
        for (contract_id, count) in &cut.ordered_commit_counts {
            let Some(lane) = self.public.get_mut(contract_id) else {
                return Err(DataPlaneError::CutChanged);
            };
            if let PublicStorage::Ordered { queue, .. } = &mut lane.storage {
                for _ in 0..*count {
                    if queue.pop_front().is_none() {
                        return Err(DataPlaneError::CutChanged);
                    }
                }
            }
        }
        self.target_generation = cut.target_generation;
        self.last_cut_ns = Some(cut.cut_ns);
        self.latest_cut = Some(cut);
        Ok(())
    }

    pub fn advance_contract_generation(
        &mut self,
        next_generation: u64,
        rollover_ns: u64,
    ) -> Result<PrivateDirective, DataPlaneError> {
        if next_generation != self.contract_generation.saturating_add(1)
            || self.last_cut_ns.is_some_and(|last| rollover_ns <= last)
        {
            return Err(DataPlaneError::InvalidContractGeneration);
        }
        self.contract_generation = next_generation;
        self.contract_generation_started_ns = rollover_ns;
        for lane in self.public.values_mut() {
            lane.storage.clear_ordered();
        }
        self.latest_cut = None;
        Ok(self.private.mark_restart(rollover_ns))
    }

    #[must_use]
    pub fn latest_cut(&self) -> Option<&ConsistentEngineCut> {
        self.latest_cut.as_ref()
    }

    #[must_use]
    pub fn retained_ordered_events(&self) -> usize {
        self.public
            .values()
            .map(|lane| match &lane.storage {
                PublicStorage::Latest => 0,
                PublicStorage::Ordered { queue, .. } => queue.len(),
            })
            .sum()
    }

    #[must_use]
    pub fn retained_private_events(&self) -> usize {
        self.private.events.len()
    }

    #[must_use]
    pub fn retained_public_payload_bytes(&self) -> usize {
        self.public
            .values()
            .map(|lane| match &lane.storage {
                PublicStorage::Latest => lane
                    .owner
                    .latest()
                    .map_or(0, |admitted| admitted.payload.len()),
                PublicStorage::Ordered { queue, .. } if queue.is_empty() => lane
                    .owner
                    .latest()
                    .map_or(0, |admitted| admitted.payload.len()),
                PublicStorage::Ordered { queue, .. } => queue
                    .iter()
                    .map(|retained| retained.admitted.payload.len())
                    .sum(),
            })
            .sum()
    }
}

fn cut_digest(
    profile: ProfileIdentity,
    contract_generation: u64,
    target_generation: u64,
    cut_ns: u64,
    active_conditional_contracts: &[&str],
    parents: &[PublicParent],
    ordered_events: &[OrderedPublicEvent],
    mandatory_invalid: &[&str],
    private: &PrivateReadiness,
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(profile.engine_id.as_bytes());
    digest.update(contract_generation.to_be_bytes());
    digest.update(target_generation.to_be_bytes());
    digest.update(cut_ns.to_be_bytes());
    for contract_id in active_conditional_contracts {
        digest.update(contract_id.as_bytes());
    }
    for parent in parents {
        digest.update(parent.contract_id.as_bytes());
        digest.update(parent.connection_generation.to_be_bytes());
        digest.update(parent.sequence.to_be_bytes());
        digest.update(parent.admission_ns.to_be_bytes());
        digest.update(parent.payload_digest);
        digest.update(parent.availability.age_ms.to_be_bytes());
        digest.update(parent.availability.reliability.to_bits().to_be_bytes());
        digest.update([u8::from(parent.availability.eligible)]);
    }
    for event in ordered_events {
        digest.update(event.contract_id.as_bytes());
        digest.update(event.connection_generation.to_be_bytes());
        digest.update(event.sequence.to_be_bytes());
        digest.update(event.admission_ns.to_be_bytes());
        digest.update(event.payload_digest);
    }
    for contract_id in mandatory_invalid {
        digest.update(contract_id.as_bytes());
    }
    digest.update([match private.mode {
        PrivateMode::Ready => 1,
        PrivateMode::Ambiguous => 2,
        PrivateMode::OffReconcileRequired => 3,
    }]);
    digest.update(private.reconcile_required_after_ns.to_be_bytes());
    digest.update(private.snapshot_version.unwrap_or_default().to_be_bytes());
    digest.update(private.account_digest.unwrap_or_default());
    update_optional_bytes(
        &mut digest,
        private.account_id.as_ref().map(String::as_bytes),
    );
    update_optional_u64(&mut digest, private.connection_generation);
    update_optional_u64(&mut digest, private.last_sequence);
    update_optional_u64(&mut digest, private.reconciled_at_ns);
    digest.update((private.retained_events as u64).to_be_bytes());
    digest.finalize().into()
}

fn update_bytes(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
}

fn update_optional_bytes(digest: &mut Sha256, bytes: Option<&[u8]>) {
    match bytes {
        Some(bytes) => {
            digest.update([1]);
            update_bytes(digest, bytes);
        }
        None => digest.update([0]),
    }
}

fn update_optional_u64(digest: &mut Sha256, value: Option<u64>) {
    digest.update([u8::from(value.is_some())]);
    digest.update(value.unwrap_or_default().to_be_bytes());
}

const fn private_fact_kind_tag(kind: PrivateFactKind) -> u8 {
    match kind {
        PrivateFactKind::DefinitiveFullFill => 1,
        PrivateFactKind::PartialFill => 2,
        PrivateFactKind::DefinitiveReject => 3,
        PrivateFactKind::DefinitiveCancel => 4,
        PrivateFactKind::OrderUpdate => 5,
        PrivateFactKind::Settlement => 6,
        PrivateFactKind::TimeoutAmbiguous => 7,
    }
}

const fn private_snapshot_section_tag(section: PrivateSnapshotSection) -> u8 {
    match section {
        PrivateSnapshotSection::Orders => 1,
        PrivateSnapshotSection::Fills => 2,
        PrivateSnapshotSection::Positions => 3,
        PrivateSnapshotSection::Settlements => 4,
    }
}

fn is_strictly_sorted_unique(values: &[String]) -> bool {
    values.windows(2).all(|pair| pair[0] < pair[1]) && values.iter().all(|value| !value.is_empty())
}

#[must_use]
pub fn shared_payload(bytes: impl Into<Vec<u8>>) -> SharedPayload {
    Arc::<[u8]>::from(bytes.into())
}

#[must_use]
pub fn shared_payload_digest(payload: &SharedPayload) -> PayloadDigest {
    payload_digest(payload)
}
