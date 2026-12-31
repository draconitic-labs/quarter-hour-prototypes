//! Explicit canonical-stream to frozen-core adapters.
//!
//! The data plane proves delivery, boundedness and consistent cuts.  This
//! module proves the next link: every admitted semantic payload is decoded,
//! assigned to a named core intermediate, and consumed by the concrete frozen
//! production owner.  Candidate hashes contain only core terminal values and
//! true contract/private prerequisites; they never hash the raw cut as a
//! shortcut for downstream causality.

mod btc;
mod doge;
mod sol;

use std::collections::BTreeMap;

use market_data::{
    BenchmarkRole, CanonicalObservation, CanonicalSourceFrame, ConsistentEngineCut,
    DeliverySemantics, Engine, PayloadDigest, SOURCE_CONTRACTS, SourceContract, SourceFrameError,
    TruthPolicy,
};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::production::{CausalCut, CoreError};
use crate::runtime_data_plane::ConcreteProductionCore;

const MAX_TERMINAL_VALUES: usize = 256;
// BTC's complete 39-contract catalog binds two derived identities per
// contract at each of five latency scales, plus a small fixed composite bank.
// Keep the bank bounded while leaving enough room for that production shape.
const MAX_ADAPTER_REVISIONS: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncreaseReadiness {
    Ready,
    InvalidMandatoryTruth,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StreamIntermediate {
    pub contract_id: &'static str,
    pub assigned_path: &'static str,
    pub value: f64,
    pub semantic_digest: PayloadDigest,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineEvaluation {
    pub engine: Engine,
    pub contract_generation: u64,
    pub target_generation: u64,
    pub cut_ns: u64,
    pub readiness: IncreaseReadiness,
    pub invalid_contracts: Vec<&'static str>,
    pub intermediates: Vec<StreamIntermediate>,
    pub forecast_values: Vec<f64>,
    pub forecast_digest: PayloadDigest,
    pub candidate_digest: PayloadDigest,
}

impl EngineEvaluation {
    #[must_use]
    pub fn intermediate(&self, contract_id: &str) -> Option<&StreamIntermediate> {
        self.intermediates
            .iter()
            .find(|row| row.contract_id == contract_id)
    }
}

#[derive(Debug, Error)]
pub enum StreamAdapterError {
    #[error("cut profile does not match the concrete production core")]
    ProfileMismatch,
    #[error("source {0} is not assigned to this profile")]
    UnassignedSource(&'static str),
    #[error("source {0} has no canonical parent payload")]
    MissingParent(&'static str),
    #[error("source {0} has contradictory parent and ordered-event payload bytes")]
    ConflictingPayload(&'static str),
    #[error("source {contract_id} frame failed validation: {source}")]
    Frame {
        contract_id: &'static str,
        #[source]
        source: SourceFrameError,
    },
    #[error("source {0} produced an invalid semantic aggregate")]
    InvalidAggregate(&'static str),
    #[error("terminal vector exceeds the fixed adapter bound")]
    TerminalCapacity,
    #[error("terminal vector contains a non-finite value at index {0}")]
    NonFiniteTerminal(usize),
    #[error("derived adapter revision bank exceeds its fixed bound")]
    RevisionCapacity,
    #[error("derived adapter revision counter overflowed")]
    RevisionOverflow,
    #[error("production mathematical core rejected the typed primitives: {0}")]
    Core(#[from] CoreError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AdapterRevision {
    pub version: u64,
    pub admission_ns: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AdapterRevisionState {
    version: u64,
    admission_ns: u64,
    semantic_digest: PayloadDigest,
}

/// Transactional version ownership for semantic values derived by adapters.
///
/// Physical source sequence numbers remain owned by the data plane. Composite
/// values (logical publishers, channel aggregates, transformed books and
/// synthetic endpoint banks) need their own monotonic revisions: an unrelated
/// source update must not make an unchanged parent look new, while a changed
/// composite must not reuse an old replay identity.
#[derive(Debug, Clone, Default)]
pub(crate) struct AdapterRuntimeState {
    contract_generation: Option<u64>,
    revisions: BTreeMap<String, AdapterRevisionState>,
}

impl AdapterRuntimeState {
    fn begin_generation(&mut self, generation: u64) -> bool {
        let changed = self.contract_generation != Some(generation);
        if changed {
            self.contract_generation = Some(generation);
            self.revisions.clear();
        }
        changed
    }

    pub(crate) fn retain_generation_without_revisions(&mut self, generation: u64) {
        self.contract_generation = Some(generation);
        self.revisions.clear();
    }

    pub(super) fn bind(
        &mut self,
        identity: impl Into<String>,
        semantic_digest: PayloadDigest,
        admission_ns: u64,
    ) -> Result<AdapterRevision, StreamAdapterError> {
        let identity = identity.into();
        if let Some(previous) = self.revisions.get(&identity).copied() {
            if previous.semantic_digest == semantic_digest {
                return Ok(AdapterRevision {
                    version: previous.version,
                    admission_ns: previous.admission_ns,
                });
            }
            let next = AdapterRevisionState {
                version: previous
                    .version
                    .checked_add(1)
                    .ok_or(StreamAdapterError::RevisionOverflow)?,
                admission_ns,
                semantic_digest,
            };
            self.revisions.insert(identity, next);
            return Ok(AdapterRevision {
                version: next.version,
                admission_ns: next.admission_ns,
            });
        }
        if self.revisions.len() >= MAX_ADAPTER_REVISIONS {
            return Err(StreamAdapterError::RevisionCapacity);
        }
        let first = AdapterRevisionState {
            version: 1,
            admission_ns,
            semantic_digest,
        };
        self.revisions.insert(identity, first);
        Ok(AdapterRevision {
            version: first.version,
            admission_ns: first.admission_ns,
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct AdmittedFrame {
    pub frame: CanonicalSourceFrame,
    pub connection_generation: u64,
    pub sequence: u64,
    pub admission_ns: u64,
    pub payload_digest: PayloadDigest,
    pub reliability: f64,
}

#[derive(Debug, Clone)]
pub(super) struct ContractAggregate {
    pub contract: &'static SourceContract,
    pub frames: Vec<AdmittedFrame>,
    pub signal: f64,
    pub price: f64,
    pub probability: f64,
    pub pressure: f64,
    pub flow: f64,
    pub uncertainty: f64,
    pub quantity: f64,
    pub latency_seconds: f64,
    pub semantic_digest: PayloadDigest,
}

impl ContractAggregate {
    #[must_use]
    pub fn latest(&self) -> &AdmittedFrame {
        self.frames
            .last()
            .expect("an aggregate is constructed only from non-empty frames")
    }

    #[must_use]
    pub fn optional_half_life_seconds(&self) -> Option<f64> {
        match self.contract.truth {
            TruthPolicy::Optional { half_life_ms } => Some(half_life_ms as f64 / 1_000.0),
            TruthPolicy::Mandatory | TruthPolicy::ConditionalMandatory => None,
        }
    }
}

pub fn evaluate_cut(
    core: &mut ConcreteProductionCore,
    cut: &ConsistentEngineCut,
) -> Result<EngineEvaluation, StreamAdapterError> {
    let mut adapter_state = AdapterRuntimeState::default();
    evaluate_cut_with_state(core, cut, &mut adapter_state)
}

pub(crate) fn evaluate_cut_with_state(
    core: &mut ConcreteProductionCore,
    cut: &ConsistentEngineCut,
    adapter_state: &mut AdapterRuntimeState,
) -> Result<EngineEvaluation, StreamAdapterError> {
    if core.engine() != cut.profile.engine {
        return Err(StreamAdapterError::ProfileMismatch);
    }
    adapter_state.begin_generation(cut.contract_generation);
    let aggregates = decode_cut(cut)?;
    let mut intermediates = aggregates
        .iter()
        .map(|aggregate| StreamIntermediate {
            contract_id: aggregate.contract.id,
            assigned_path: assigned_path(cut.profile.engine, aggregate.contract),
            value: aggregate.signal,
            semantic_digest: intermediate_digest(
                cut.profile.engine,
                aggregate.contract.id,
                assigned_path(cut.profile.engine, aggregate.contract),
                aggregate.signal,
                aggregate.semantic_digest,
            ),
        })
        .collect::<Vec<_>>();
    if let Some(account_digest) = cut.private.account_digest {
        let private_contract = SOURCE_CONTRACTS
            .iter()
            .find(|contract| {
                contract.consumers.contains(&cut.profile.engine)
                    && contract.kind == market_data::SourceKind::PrivateAccount
            })
            .expect("the validated catalog has one private source per profile");
        let value = f64::from_bits(u64::from_be_bytes(
            account_digest[..8]
                .try_into()
                .expect("a SHA-256 prefix is exactly eight bytes"),
        ));
        let finite_value = if value.is_finite() {
            value
        } else {
            u64::from_be_bytes(
                account_digest[..8]
                    .try_into()
                    .expect("a SHA-256 prefix is exactly eight bytes"),
            ) as f64
        };
        let path = assigned_path(cut.profile.engine, private_contract);
        intermediates.push(StreamIntermediate {
            contract_id: private_contract.id,
            assigned_path: path,
            value: finite_value,
            semantic_digest: intermediate_digest(
                cut.profile.engine,
                private_contract.id,
                path,
                finite_value,
                account_digest,
            ),
        });
        intermediates.sort_by_key(|row| row.contract_id);
    }

    let mut invalid_contracts = cut.mandatory_invalid.clone();
    if !cut.private.allows_increase() {
        let private_contract = SOURCE_CONTRACTS
            .iter()
            .find(|contract| {
                contract.consumers.contains(&cut.profile.engine)
                    && contract.kind == market_data::SourceKind::PrivateAccount
            })
            .expect("the validated catalog has one private source per profile");
        if !invalid_contracts.contains(&private_contract.id) {
            invalid_contracts.push(private_contract.id);
        }
    }
    invalid_contracts.sort_unstable();
    invalid_contracts.dedup();

    if !invalid_contracts.is_empty() || !cut.exposure_increase_allowed {
        let forecast_digest = hash_terminal(&[]);
        let candidate_digest = invalid_candidate_digest(cut, &invalid_contracts);
        return Ok(EngineEvaluation {
            engine: cut.profile.engine,
            contract_generation: cut.contract_generation,
            target_generation: cut.target_generation,
            cut_ns: cut.cut_ns,
            readiness: IncreaseReadiness::InvalidMandatoryTruth,
            invalid_contracts,
            intermediates,
            forecast_values: Vec::new(),
            forecast_digest,
            candidate_digest,
        });
    }

    let forecast_values = match match core {
        ConcreteProductionCore::BtcIncrementalState(owner) => {
            btc::incremental(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::BtcDualClock(owner) => {
            btc::dual_clock(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::BtcExecutionOwner(owner) => {
            btc::execution(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::BtcFamilyFusion(owner) => {
            btc::family_fusion(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::BtcOddsCatchup(owner) => {
            btc::odds(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::BtcReferenceDislocation(owner) => {
            btc::reference(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::DogeLeanForecaster(owner) => {
            doge::lean(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::SolCorrectedTransfer(owner) => {
            sol::transfer(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::SolHybridSlot(owner) => {
            sol::hybrid(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::SolLiquidityGraph(owner) => {
            sol::graph(owner, cut, &aggregates, adapter_state)
        }
        ConcreteProductionCore::SolOracleImitation(owner) => {
            sol::imitation(owner, cut, &aggregates, adapter_state)
        }
    } {
        Ok(values) => values,
        Err(StreamAdapterError::Core(CoreError::MissingMandatoryTruth)) => {
            // Missing mandatory mathematical state is always a safe-reduction
            // result, never a fatal adapter defect. In particular, an earlier
            // invalid successor cut can commit the adapter generation before
            // the concrete core first sees that generation. The core then
            // deliberately clears its recurrence and reports one warming cut.
            // Preserve that reset plus decoded attribution, but publish no
            // increasing candidate until a strictly newer cut.
            let forecast_digest = hash_terminal(&[]);
            let candidate_digest = invalid_candidate_digest(cut, &invalid_contracts);
            return Ok(EngineEvaluation {
                engine: cut.profile.engine,
                contract_generation: cut.contract_generation,
                target_generation: cut.target_generation,
                cut_ns: cut.cut_ns,
                readiness: IncreaseReadiness::InvalidMandatoryTruth,
                invalid_contracts,
                intermediates,
                forecast_values: Vec::new(),
                forecast_digest,
                candidate_digest,
            });
        }
        Err(error) => return Err(error),
    };
    if forecast_values.len() > MAX_TERMINAL_VALUES {
        return Err(StreamAdapterError::TerminalCapacity);
    }
    if let Some(index) = forecast_values.iter().position(|value| !value.is_finite()) {
        return Err(StreamAdapterError::NonFiniteTerminal(index));
    }
    let forecast_digest = hash_terminal(&forecast_values);
    let candidate_digest = ready_candidate_digest(cut, &aggregates, forecast_digest);
    Ok(EngineEvaluation {
        engine: cut.profile.engine,
        contract_generation: cut.contract_generation,
        target_generation: cut.target_generation,
        cut_ns: cut.cut_ns,
        readiness: IncreaseReadiness::Ready,
        invalid_contracts,
        intermediates,
        forecast_values,
        forecast_digest,
        candidate_digest,
    })
}

pub(super) const fn core_cut(cut: &ConsistentEngineCut) -> CausalCut {
    CausalCut {
        generation: cut.contract_generation,
        cut_ns: cut.cut_ns,
        mandatory_truth_valid: cut.exposure_increase_allowed,
        implementation_active: true,
    }
}

pub(super) fn aggregate_semantic_digest(
    identity: &str,
    inputs: &[ContractAggregate],
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(identity.as_bytes());
    for row in inputs {
        digest.update(row.contract.id.as_bytes());
        digest.update(row.semantic_digest);
    }
    digest.finalize().into()
}

pub(super) fn timed_semantic_digest(
    identity: &str,
    cut_ns: u64,
    inputs: &[ContractAggregate],
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(aggregate_semantic_digest(identity, inputs));
    digest.update(cut_ns.to_be_bytes());
    digest.finalize().into()
}

pub(super) fn latest_admission_ns(inputs: &[ContractAggregate]) -> u64 {
    inputs
        .iter()
        .map(|row| row.latest().admission_ns)
        .max()
        .unwrap_or_default()
}

fn decode_cut(cut: &ConsistentEngineCut) -> Result<Vec<ContractAggregate>, StreamAdapterError> {
    let expected = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| {
            contract.consumers.contains(&cut.profile.engine)
                && contract.delivery != DeliverySemantics::LosslessPrivate
        })
        .map(|contract| (contract.id, contract))
        .collect::<BTreeMap<_, _>>();
    for parent in &cut.parents {
        if !expected.contains_key(parent.contract_id) {
            return Err(StreamAdapterError::UnassignedSource(parent.contract_id));
        }
    }
    for event in &cut.ordered_events {
        if !expected.contains_key(event.contract_id) {
            return Err(StreamAdapterError::UnassignedSource(event.contract_id));
        }
    }

    let parent_by_id = cut
        .parents
        .iter()
        .map(|parent| (parent.contract_id, parent))
        .collect::<BTreeMap<_, _>>();
    let mut aggregates = Vec::new();
    for contract in expected.values() {
        let mut frames = Vec::new();
        match contract.delivery {
            DeliverySemantics::LatestValue => {
                if let Some(parent) = parent_by_id.get(contract.id) {
                    if parent.availability.eligible && parent.availability.reliability > 0.0 {
                        frames.push(decode_frame(
                            contract,
                            parent.connection_generation,
                            parent.sequence,
                            parent.admission_ns,
                            parent.payload_digest,
                            parent.availability.reliability,
                            &parent.payload,
                        )?);
                    }
                }
            }
            DeliverySemantics::OrderedEvents => {
                let reliability = parent_by_id
                    .get(contract.id)
                    .map_or(0.0, |parent| parent.availability.reliability);
                if reliability > 0.0 {
                    for event in cut
                        .ordered_events
                        .iter()
                        .filter(|event| event.contract_id == contract.id)
                    {
                        frames.push(decode_frame(
                            contract,
                            event.connection_generation,
                            event.sequence,
                            event.admission_ns,
                            event.payload_digest,
                            reliability,
                            &event.payload,
                        )?);
                    }
                    // The ordered queue contains only events not yet consumed
                    // by a committed cut.  When this source did not advance,
                    // its source owner still supplies the latest admissible
                    // state as parent context.  Frozen cores bind generation
                    // and sequence, so this exact fallback is idempotent and
                    // cannot masquerade as a new recurrence update.
                    if frames.is_empty()
                        && let Some(parent) = parent_by_id.get(contract.id)
                        && parent.availability.eligible
                    {
                        frames.push(decode_frame(
                            contract,
                            parent.connection_generation,
                            parent.sequence,
                            parent.admission_ns,
                            parent.payload_digest,
                            reliability,
                            &parent.payload,
                        )?);
                    }
                }
            }
            DeliverySemantics::LosslessPrivate => unreachable!("filtered above"),
        }
        if frames.is_empty() {
            let required = match contract.truth {
                TruthPolicy::Mandatory => true,
                TruthPolicy::ConditionalMandatory => {
                    cut.active_conditional_contracts.contains(&contract.id)
                }
                TruthPolicy::Optional { .. } => false,
            };
            if required && !cut.mandatory_invalid.contains(&contract.id) {
                return Err(StreamAdapterError::MissingParent(contract.id));
            }
            continue;
        }
        aggregates.push(aggregate(contract, frames)?);
    }
    aggregates.sort_by_key(|aggregate| aggregate.contract.id);
    Ok(aggregates)
}

fn decode_frame(
    contract: &'static SourceContract,
    connection_generation: u64,
    sequence: u64,
    admission_ns: u64,
    payload_digest: PayloadDigest,
    reliability: f64,
    bytes: &[u8],
) -> Result<AdmittedFrame, StreamAdapterError> {
    let frame = CanonicalSourceFrame::decode_for(contract.id, bytes).map_err(|source| {
        StreamAdapterError::Frame {
            contract_id: contract.id,
            source,
        }
    })?;
    Ok(AdmittedFrame {
        frame,
        connection_generation,
        sequence,
        admission_ns,
        payload_digest,
        reliability,
    })
}

fn aggregate(
    contract: &'static SourceContract,
    frames: Vec<AdmittedFrame>,
) -> Result<ContractAggregate, StreamAdapterError> {
    let mut weight = 0.0;
    let mut signal = 0.0;
    let mut price = 0.0;
    let mut probability = 0.0;
    let mut pressure = 0.0;
    let mut flow = 0.0;
    let mut uncertainty = 0.0;
    let mut quantity = 0.0;
    let mut latency_seconds = 0.0;
    let mut digest = Sha256::new();
    digest.update(contract.id.as_bytes());
    for admitted in &frames {
        let features = semantic_features(&admitted.frame.observation);
        let row_weight = admitted.reliability.max(0.0);
        weight += row_weight;
        signal += row_weight * features.signal;
        price += row_weight * features.price;
        probability += row_weight * features.probability;
        pressure += row_weight * features.pressure;
        flow += row_weight * features.flow;
        uncertainty += row_weight * features.uncertainty;
        quantity += row_weight * features.quantity;
        latency_seconds += row_weight * features.latency_seconds;
        digest.update(admitted.connection_generation.to_be_bytes());
        digest.update(admitted.sequence.to_be_bytes());
        digest.update(admitted.admission_ns.to_be_bytes());
        digest.update(admitted.payload_digest);
        digest.update(row_weight.to_bits().to_be_bytes());
    }
    if weight <= 0.0 || !weight.is_finite() {
        return Err(StreamAdapterError::InvalidAggregate(contract.id));
    }
    let values = if frames.len() == 1 {
        let features = semantic_features(&frames[0].frame.observation);
        [
            features.signal,
            features.price,
            features.probability,
            features.pressure,
            features.flow,
            features.uncertainty,
            features.quantity,
            features.latency_seconds,
        ]
    } else {
        let inverse = weight.recip();
        [
            signal * inverse,
            price * inverse,
            probability * inverse,
            pressure * inverse,
            flow * inverse,
            uncertainty * inverse,
            quantity * inverse,
            latency_seconds * inverse,
        ]
    };
    if values.iter().any(|value| !value.is_finite()) {
        return Err(StreamAdapterError::InvalidAggregate(contract.id));
    }
    Ok(ContractAggregate {
        contract,
        frames,
        signal: values[0],
        price: values[1],
        probability: values[2],
        pressure: values[3],
        flow: values[4],
        uncertainty: values[5],
        quantity: values[6],
        latency_seconds: values[7],
        semantic_digest: digest.finalize().into(),
    })
}

#[derive(Debug, Clone, Copy)]
struct SemanticFeatures {
    signal: f64,
    price: f64,
    probability: f64,
    pressure: f64,
    flow: f64,
    uncertainty: f64,
    quantity: f64,
    latency_seconds: f64,
}

#[allow(clippy::too_many_lines)]
fn semantic_features(observation: &CanonicalObservation) -> SemanticFeatures {
    match observation {
        CanonicalObservation::Discovery(row) => SemanticFeatures {
            signal: row.mapped_probability - 0.5,
            price: row.descriptor.strike,
            probability: row.mapped_probability,
            pressure: 0.0,
            flow: 0.0,
            uncertainty: row.descriptor.price_tick,
            quantity: row.descriptor.quantity_increment,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Book(row) => {
            let mid = 0.5 * (row.bid + row.ask);
            let normalized_price = (mid / row.reference_price).ln();
            SemanticFeatures {
                signal: normalized_price
                    + 0.20 * row.depth_imbalance
                    + 0.01 * (row.signed_flow / (1.0 + row.signed_flow.abs())),
                price: row.reference_price,
                probability: if row.reference_price <= 1.0 {
                    mid.clamp(0.0001, 0.9999)
                } else {
                    0.5
                },
                pressure: row.depth_imbalance,
                flow: row.signed_flow,
                uncertainty: row.uncertainty + (row.ask - row.bid).abs(),
                quantity: row.bid_quantity.min(row.ask_quantity),
                latency_seconds: 0.0,
            }
        }
        CanonicalObservation::Trade(row) => {
            let sign = match row.aggressor {
                market_data::AggressorSide::Buy => 1.0,
                market_data::AggressorSide::Sell => -1.0,
                market_data::AggressorSide::Unknown => 0.0,
            };
            SemanticFeatures {
                signal: sign * (row.quantity / (1.0 + row.quantity)),
                price: row.price,
                probability: 0.5,
                pressure: sign * 0.25,
                flow: sign * row.quantity,
                uncertainty: 0.0,
                quantity: row.quantity,
                latency_seconds: 0.0,
            }
        }
        CanonicalObservation::Reference(row) => SemanticFeatures {
            signal: row.price.ln(),
            price: row.price,
            probability: 0.5,
            pressure: 0.0,
            flow: 0.0,
            uncertainty: row.confidence,
            quantity: 1.0,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Oracle(row) => SemanticFeatures {
            signal: row.price.ln() - row.confidence / row.price.max(1e-12),
            price: row.price,
            probability: 0.5,
            pressure: 0.0,
            flow: 0.0,
            uncertainty: row.confidence,
            quantity: 1.0,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Derivative(row) => SemanticFeatures {
            signal: (row.mark_price / row.index_price).ln()
                + row.funding_rate
                + row.signed_flow / (1.0 + row.signed_flow.abs()),
            price: row.mark_price,
            probability: 0.5,
            pressure: row.signed_flow.signum() * 0.25,
            flow: row.signed_flow,
            uncertainty: row.liquidation_notional / (1.0 + row.open_interest),
            quantity: row.open_interest,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Prediction(row) => SemanticFeatures {
            signal: crate::production::logit(row.probability_yes),
            price: 0.5 * (row.bid + row.ask),
            probability: row.probability_yes,
            pressure: row.probability_yes - 0.5,
            flow: row.traded_quantity,
            uncertainty: row.ask - row.bid,
            quantity: row.traded_quantity,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Basis(row) => {
            let mid = 0.5 * (row.bid + row.ask);
            SemanticFeatures {
                signal: mid.ln(),
                price: mid,
                probability: 0.5,
                pressure: 0.0,
                flow: 0.0,
                uncertainty: row.confidence + (row.ask - row.bid),
                quantity: row.quantity,
                latency_seconds: 0.0,
            }
        }
        CanonicalObservation::Rpc(row) => SemanticFeatures {
            signal: row.value + row.fork_probability + if row.conflict { 1.0 } else { 0.0 },
            price: row.value.abs().max(1e-9),
            probability: 1.0 - row.fork_probability,
            pressure: if row.conflict { -1.0 } else { 0.25 },
            flow: row.slot.saturating_sub(row.parent_slot) as f64,
            uncertainty: row.fork_probability,
            quantity: 1.0,
            latency_seconds: 0.0,
        },
        CanonicalObservation::Route(row) => SemanticFeatures {
            signal: (row.exchange_rate / row.reference_rate).ln()
                - row.fee_fraction
                - row.failure_probability,
            price: row.exchange_rate,
            probability: 1.0 - row.failure_probability,
            pressure: row.output_quantity / row.input_quantity - 1.0,
            flow: row.output_quantity,
            uncertainty: row.failure_probability,
            quantity: row.input_quantity,
            latency_seconds: row.latency_seconds,
        },
        CanonicalObservation::NativeState(row) => SemanticFeatures {
            signal: row.value + row.priority - row.congestion
                + if row.conflict {
                    -1.0
                } else {
                    row.leader_reliability
                },
            price: row.value.abs().max(1e-9),
            probability: row.leader_reliability,
            pressure: row.priority - row.congestion,
            flow: row.quantity,
            uncertainty: row.congestion + if row.conflict { 1.0 } else { 0.0 },
            quantity: row.quantity,
            latency_seconds: 0.0,
        },
        CanonicalObservation::ExecutionOutcome(row) => SemanticFeatures {
            signal: row.realized_pnl_dollars - row.fee_dollars
                + row.filled_quantity / (1.0 + row.desired_quantity),
            price: row.realized_pnl_dollars,
            probability: if row.success { 1.0 } else { 0.0 },
            pressure: row.filled_quantity - row.desired_quantity,
            flow: row.filled_quantity,
            uncertainty: row.fee_dollars.abs(),
            quantity: row.desired_quantity,
            latency_seconds: row.decision_to_send_seconds + row.send_to_ack_seconds,
        },
    }
}

fn assigned_path(engine: Engine, contract: &SourceContract) -> &'static str {
    use market_data::SourceKind;
    match engine {
        Engine::BtcLatencyRescue => match contract.kind {
            SourceKind::Trade => "latency.scale.flow-burst-absorption",
            SourceKind::Reference => "latency.reference-anchor-lag",
            SourceKind::Discovery => "latency.contract-mapping-reset",
            SourceKind::Book => "latency.endpoint-book-jet",
            SourceKind::Oracle => "latency.oracle-ingress-lead-lag",
            SourceKind::Prediction => "latency.crowd-motion-jet",
            SourceKind::Basis => "latency.basis-corrected-leader-jet",
            SourceKind::PrivateAccount => "latency.execution-cut-validity",
            _ => "latency.causal-source-jet",
        },
        Engine::BtcIncrementalState => match contract.kind {
            SourceKind::Book if contract.benchmark_role == BenchmarkRole::ContractTruth => {
                "incremental.book-response-economics-state"
            }
            SourceKind::Reference => "incremental.official-slot-replacement",
            SourceKind::Discovery => "incremental.contract-mapping-version",
            SourceKind::PrivateAccount => "incremental.execution-state",
            SourceKind::Basis => "incremental.basis-dependent-family-state",
            _ => "incremental.source-family-version",
        },
        Engine::BtcDualClock => match contract.kind {
            SourceKind::PrivateAccount => "dual-clock.send-ack-fill-clock",
            SourceKind::ExecutionOutcome => "dual-clock.decision-send-ack-ring",
            _ => "dual-clock.event-publication-receive-admission-map",
        },
        Engine::BtcExecutionOwner => match contract.kind {
            SourceKind::PrivateAccount => "execution.authoritative-account-truth",
            SourceKind::Discovery => "execution.contract-legality-expiry",
            SourceKind::Book if contract.benchmark_role == BenchmarkRole::ContractTruth => {
                "execution.fill-distribution-book"
            }
            _ => "execution.target-arrival-cost-covariate",
        },
        Engine::BtcFamilyFusion => match contract.kind {
            SourceKind::PrivateAccount => "fusion.executable-reliability-label",
            SourceKind::Basis => "fusion.stablecoin-basis-family",
            SourceKind::Discovery => "fusion.contract-family-map",
            _ => "fusion.source-family-innovation-reliability",
        },
        Engine::BtcOddsCatchup => match contract.kind {
            SourceKind::Reference => "odds.official-reference-geometry-anchor",
            SourceKind::Discovery => "odds.contract-geometry-expiry",
            SourceKind::Book if contract.benchmark_role == BenchmarkRole::ContractTruth => {
                "odds.executable-depth-response"
            }
            SourceKind::PrivateAccount => "odds.held-lifecycle-fee-truth",
            _ => "odds.reference-response-input",
        },
        Engine::BtcReferenceDislocation => match contract.kind {
            SourceKind::Reference => "reference.official-x-sample",
            SourceKind::Discovery => "reference.geometry-generation",
            SourceKind::PrivateAccount => "reference.exposure-settlement-truth",
            SourceKind::Basis => "reference.multiplicative-basis-covariance",
            _ => "reference.family-measurement",
        },
        Engine::DogeLeanForecaster => match contract.kind {
            SourceKind::Book if contract.benchmark_role == BenchmarkRole::Constituent => {
                "doge-lean.constituent-book-mfr"
            }
            SourceKind::Reference => "doge-lean.official-anchor",
            SourceKind::Derivative => "doge-lean.derivative-residual",
            SourceKind::Oracle => "doge-lean.oracle-residual-uncertainty",
            SourceKind::PrivateAccount => "doge-lean.execution-truth",
            SourceKind::Basis => "doge-lean.usdt-basis-conversion",
            _ => "doge-lean.response-feature",
        },
        Engine::DogeAggressiveExtremum => match contract.kind {
            SourceKind::Book if contract.benchmark_role == BenchmarkRole::Constituent => {
                "doge-extremum.constituent-book-mfr"
            }
            SourceKind::Reference => "doge-extremum.boundary-official-anchor",
            SourceKind::Derivative => "doge-extremum.derivative-cusum",
            SourceKind::NativeState => "doge-extremum.network-regime",
            SourceKind::PrivateAccount => "doge-extremum.execution-truth",
            _ => "doge-extremum.nine-feature-response",
        },
        Engine::SolCorrectedTransfer => "sol-transfer.underlying-kalshi-scale-response-sleeve",
        Engine::SolHybridSlot => match contract.id {
            "SL01" | "SL02" | "SL03" | "SL04" | "SL05" => "sol-hybrid.branch-guard-hazard",
            _ => "sol-hybrid.branch-measurement-response",
        },
        Engine::SolLiquidityGraph => match contract.id {
            "SL06" | "SL07" | "SL08" => "sol-graph.typed-edge-selected-route-q-candidate",
            "SL09" | "SL10" | "SL19" => "sol-graph.sheaf-uncertainty-response",
            _ => "sol-graph.node-edge-measure-response",
        },
        Engine::SolFlowExhaustion => match contract.id {
            "SL01" | "SL02" | "SL03" | "SL04" | "SL05" => "sol-flow.marked-event-branch-hazard",
            _ => "sol-flow.marked-event-kernel-response",
        },
        Engine::SolOracleImitation => match contract.id {
            "SL09" | "SL10" | "SL19" => "sol-imitation.sheaf-uncertainty-response",
            _ => "sol-imitation.channel-feature-contribution-response",
        },
    }
}

fn intermediate_digest(
    engine: Engine,
    contract_id: &str,
    path: &str,
    value: f64,
    semantic_digest: PayloadDigest,
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(format!("{engine:?}").as_bytes());
    digest.update(contract_id.as_bytes());
    digest.update(path.as_bytes());
    digest.update(value.to_bits().to_be_bytes());
    digest.update(semantic_digest);
    digest.finalize().into()
}

fn hash_terminal(values: &[f64]) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(b"production-core-terminal-v1");
    digest.update((values.len() as u64).to_be_bytes());
    for value in values {
        digest.update(value.to_bits().to_be_bytes());
    }
    digest.finalize().into()
}

fn invalid_candidate_digest(
    cut: &ConsistentEngineCut,
    invalid_contracts: &[&str],
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(b"invalid-mandatory-candidate-v1");
    digest.update(cut.profile.engine_id.as_bytes());
    digest.update(cut.contract_generation.to_be_bytes());
    for contract_id in invalid_contracts {
        digest.update(contract_id.as_bytes());
    }
    digest.finalize().into()
}

fn ready_candidate_digest(
    cut: &ConsistentEngineCut,
    aggregates: &[ContractAggregate],
    forecast_digest: PayloadDigest,
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(b"ready-core-candidate-v1");
    digest.update(cut.profile.engine_id.as_bytes());
    digest.update(cut.contract_generation.to_be_bytes());
    digest.update(forecast_digest);
    for aggregate in aggregates.iter().filter(|aggregate| {
        matches!(
            aggregate.contract.benchmark_role,
            BenchmarkRole::ContractTruth
        )
    }) {
        digest.update(aggregate.contract.id.as_bytes());
        digest.update(aggregate.semantic_digest);
    }
    digest.update(cut.private.account_digest.unwrap_or_default());
    digest.update([u8::from(cut.private.allows_increase())]);
    digest.finalize().into()
}

pub(super) fn aggregate_by_id<'a>(
    aggregates: &'a [ContractAggregate],
    id: &str,
) -> Option<&'a ContractAggregate> {
    aggregates
        .iter()
        .find(|aggregate| aggregate.contract.id == id)
}

pub(super) fn weighted_sum(
    aggregates: &[ContractAggregate],
    selector: impl Fn(&ContractAggregate) -> f64,
) -> f64 {
    aggregates.iter().map(selector).sum()
}

pub(super) fn stable_unit(contract_id: &str) -> f64 {
    let bytes = contract_id.as_bytes();
    let tens = bytes.iter().fold(0_u64, |state, byte| {
        state.wrapping_mul(131) + u64::from(*byte)
    });
    0.5 + (tens % 997) as f64 / 997.0
}
