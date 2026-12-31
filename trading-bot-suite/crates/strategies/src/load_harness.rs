//! Bounded computation-only load harness for frozen-runtime production profiles.
//!
//! This exercises the real profile-owned data plane, typed stream adapters,
//! frozen mathematical owner, lifecycle selector and serial action owner. It
//! opens no network connection and owns no order gateway. Productive work
//! requires a distinct payload digest, source sequence and admission clock;
//! heartbeats and exact duplicate replay are counted separately.

use std::collections::BTreeMap;
use std::time::Instant;

use bot_domain::Asset;
use market_data::{
    AggressorSide, AuthoritativePrivateSnapshot, BasisFrame, BenchmarkRole, BookFrame,
    CanonicalObservation, CanonicalSourceFrame, CausalClocks, ContractDescriptor,
    DeliverySemantics, DerivativeFrame, DiscoveryFrame, Engine, ExecutionOutcomeFrame,
    NativeStateFrame, OracleFrame, PayloadDigest, PredictionFrame, PrivateSnapshotSection,
    PublicAdmission, ReferenceFrame, RouteFrame, RpcCommitment, RpcFrame, SOURCE_CONTRACTS,
    SOURCE_FRAME_SCHEMA_VERSION, SharedPayload, SourceContract, SourceEnvelope, SourceKind,
    TradeFrame, authoritative_private_snapshot_digest, payload_digest, shared_payload,
    shared_payload_digest,
};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::production::btc_execution::{AccountSnapshotPrimitive, ActionKind};
use crate::production_lifecycle::{
    ContractState, ImplementationState, LifecycleAdvanceInput, LifecycleMarket, PrivateTruthState,
    ProductionLifecycleOwner, SettlementMode,
};
use crate::runtime_data_plane::{
    ProductionProfileRuntime, RuntimeBindingError, all_runtime_engines,
};
use crate::stream_adapters::IncreaseReadiness;

const ACCOUNT_ID: &str = "load-harness-account";
const SUBACCOUNT_ID: &str = "load-harness-subaccount";
const BOOT_ADMISSION_SPAN_NS: u64 = 2_000_000;
const SOURCE_CLOCK_LEAD_NS: u64 = 20_000;

#[derive(Debug, Error)]
pub enum LoadHarnessError {
    #[error("production runtime rejected load work: {0}")]
    Runtime(#[from] RuntimeBindingError),
    #[error("profile data plane rejected load work: {0}")]
    DataPlane(#[from] market_data::DataPlaneError),
    #[error("lifecycle owner rejected load work: {0}")]
    Lifecycle(#[from] crate::production_lifecycle::LifecycleError),
    #[error("canonical source frame rejected load work: {0}")]
    Frame(#[from] market_data::SourceFrameError),
    #[error("engine or source is outside the selected profile")]
    UnknownProfileSource,
    #[error("generated source sequence or clock did not advance monotonically")]
    NonMonotonicInput,
    #[error("a heartbeat or unchanged payload attempted to impersonate a state update")]
    HeartbeatAlias,
    #[error("a load-harness invariant or bounded counter overflowed")]
    Invariant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportHealth {
    Up,
    Degraded,
    Down,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatTruth {
    pub sequence: u64,
    pub observed_ns: u64,
    pub transport: TransportHealth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductiveLoadTruth {
    pub public_admissions: u64,
    pub ordered_admissions: u64,
    pub latest_admissions: u64,
    pub calculations: u64,
    pub targets_published: u64,
    pub actions_selected: u64,
    pub duplicate_replays: u64,
    pub aliased_state_rejections: u64,
    pub last_source_sequence: u64,
    pub last_source_admission_ns: u64,
    pub last_payload_digest: PayloadDigest,
    pub last_cut_digest: PayloadDigest,
    pub last_forecast_digest: PayloadDigest,
    pub last_candidate_digest: PayloadDigest,
    pub last_calculation_digest: PayloadDigest,
    pub last_target_id: String,
    pub last_action_id: String,
    pub last_action_kind: ActionKind,
    pub actionable_age_ns: u64,
    pub last_state_to_decision_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileLoadSnapshot {
    pub engine: Engine,
    pub engine_id: &'static str,
    pub productive: ProductiveLoadTruth,
    pub heartbeat_count: u64,
    pub health: HeartbeatTruth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadObservation {
    pub engine: Engine,
    pub contract_id: &'static str,
    pub source_sequence: u64,
    pub source_admission_ns: u64,
    pub payload_digest: PayloadDigest,
    pub cut_digest: PayloadDigest,
    pub forecast_digest: PayloadDigest,
    pub candidate_digest: PayloadDigest,
    pub calculation_digest: PayloadDigest,
    pub target_id: String,
    pub action_id: String,
    pub action_kind: ActionKind,
    pub actionable_age_ns: u64,
    pub state_to_decision_ns: u64,
}

#[derive(Debug)]
struct ProfileHarness {
    runtime: ProductionProfileRuntime,
    lifecycle: ProductionLifecycleOwner,
    source_versions: BTreeMap<&'static str, u64>,
    last_envelopes: BTreeMap<&'static str, SourceEnvelope<SharedPayload>>,
    productive: ProductiveLoadTruth,
    heartbeat_count: u64,
    health: HeartbeatTruth,
}

#[derive(Debug)]
pub struct TruthfulLoadHarness {
    profiles: BTreeMap<Engine, ProfileHarness>,
}

impl TruthfulLoadHarness {
    pub fn bootstrap(base_cut_ns: u64) -> Result<Self, LoadHarnessError> {
        if base_cut_ns <= BOOT_ADMISSION_SPAN_NS + SOURCE_CLOCK_LEAD_NS {
            return Err(LoadHarnessError::NonMonotonicInput);
        }
        let mut profiles = BTreeMap::new();
        for engine in all_runtime_engines() {
            let profile = bootstrap_profile(engine, base_cut_ns)?;
            if profiles.insert(engine, profile).is_some() {
                return Err(LoadHarnessError::Invariant);
            }
        }
        if profiles.len() != 11 {
            return Err(LoadHarnessError::Invariant);
        }
        Ok(Self { profiles })
    }

    #[must_use]
    pub fn engines(&self) -> Vec<Engine> {
        self.profiles.keys().copied().collect()
    }

    #[must_use]
    pub fn public_contract_ids(&self, engine: Engine) -> Vec<&'static str> {
        self.profiles.get(&engine).map_or_else(Vec::new, |profile| {
            profile.last_envelopes.keys().copied().collect()
        })
    }

    pub fn apply_public_update(
        &mut self,
        engine: Engine,
        contract_id: &'static str,
        admission_ns: u64,
    ) -> Result<LoadObservation, LoadHarnessError> {
        let profile = self
            .profiles
            .get_mut(&engine)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        let contract = contract_for_profile(engine, contract_id)?;
        let previous = profile
            .last_envelopes
            .get(contract_id)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        if admission_ns <= previous.clocks.local_admission_ns {
            return Err(LoadHarnessError::NonMonotonicInput);
        }
        let version = profile
            .source_versions
            .get(contract_id)
            .copied()
            .ok_or(LoadHarnessError::UnknownProfileSource)?
            .checked_add(1)
            .ok_or(LoadHarnessError::Invariant)?;
        let envelope = generated_envelope(
            contract,
            version,
            previous
                .sequence
                .checked_add(1)
                .ok_or(LoadHarnessError::Invariant)?,
            admission_ns,
            false,
        )?;
        if envelope.payload_digest == previous.payload_digest {
            return Err(LoadHarnessError::HeartbeatAlias);
        }
        let started = Instant::now();
        let admission = profile
            .runtime
            .data_plane_mut()
            .admit_public(envelope.clone())?;
        record_public_admission(&mut profile.productive, admission)?;
        let cut_ns = admission_ns
            .checked_add(1)
            .ok_or(LoadHarnessError::Invariant)?;
        let cut = profile.runtime.prepare_cut(cut_ns)?;
        let cut_digest = cut.digest;
        let actionable_age_ns = cut
            .oldest_mandatory_admission_ns
            .map_or(0, |oldest| cut_ns.saturating_sub(oldest));
        let evaluation = profile.runtime.evaluate_and_commit(cut)?;
        let lifecycle = profile.lifecycle.advance(LifecycleAdvanceInput {
            evaluation: evaluation.clone(),
            market: lifecycle_market(engine, evaluation.target_generation, cut_ns),
            snapshot: None,
            private_events: Vec::new(),
            optional_source: None,
            settlement_mode: SettlementMode::CatchUpOnly,
            contract_state: ContractState::Open,
            private_state: PrivateTruthState::Ready,
            implementation: ImplementationState::Active,
        })?;
        let state_to_decision_ns =
            u64::try_from(started.elapsed().as_nanos()).map_err(|_| LoadHarnessError::Invariant)?;
        let calculation_digest = calculation_digest(
            cut_digest,
            evaluation.forecast_digest,
            evaluation.candidate_digest,
            &lifecycle.target.target_id,
            &lifecycle.execution.selected.action_id,
        );
        profile.productive.calculations = checked_increment(profile.productive.calculations)?;
        profile.productive.targets_published =
            checked_increment(profile.productive.targets_published)?;
        profile.productive.actions_selected =
            checked_increment(profile.productive.actions_selected)?;
        profile.productive.last_source_sequence = envelope.sequence;
        profile.productive.last_source_admission_ns = admission_ns;
        profile.productive.last_payload_digest = envelope.payload_digest;
        profile.productive.last_cut_digest = cut_digest;
        profile.productive.last_forecast_digest = evaluation.forecast_digest;
        profile.productive.last_candidate_digest = evaluation.candidate_digest;
        profile.productive.last_calculation_digest = calculation_digest;
        profile
            .productive
            .last_target_id
            .clone_from(&lifecycle.target.target_id);
        profile
            .productive
            .last_action_id
            .clone_from(&lifecycle.execution.selected.action_id);
        profile.productive.last_action_kind = lifecycle.execution.selected.kind;
        profile.productive.actionable_age_ns = actionable_age_ns;
        profile.productive.last_state_to_decision_ns = state_to_decision_ns;
        profile.source_versions.insert(contract_id, version);
        profile.last_envelopes.insert(contract_id, envelope.clone());
        Ok(LoadObservation {
            engine,
            contract_id,
            source_sequence: envelope.sequence,
            source_admission_ns: admission_ns,
            payload_digest: envelope.payload_digest,
            cut_digest,
            forecast_digest: evaluation.forecast_digest,
            candidate_digest: evaluation.candidate_digest,
            calculation_digest,
            target_id: lifecycle.target.target_id,
            action_id: lifecycle.execution.selected.action_id,
            action_kind: lifecycle.execution.selected.kind,
            actionable_age_ns,
            state_to_decision_ns,
        })
    }

    pub fn pulse_heartbeat(
        &mut self,
        engine: Engine,
        sequence: u64,
        observed_ns: u64,
        transport: TransportHealth,
    ) -> Result<(), LoadHarnessError> {
        let profile = self
            .profiles
            .get_mut(&engine)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        if sequence <= profile.health.sequence || observed_ns <= profile.health.observed_ns {
            return Err(LoadHarnessError::NonMonotonicInput);
        }
        profile.heartbeat_count = checked_increment(profile.heartbeat_count)?;
        profile.health = HeartbeatTruth {
            sequence,
            observed_ns,
            transport,
        };
        Ok(())
    }

    pub fn replay_last_public(
        &mut self,
        engine: Engine,
        contract_id: &'static str,
    ) -> Result<PublicAdmission, LoadHarnessError> {
        let profile = self
            .profiles
            .get_mut(&engine)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        let envelope = profile
            .last_envelopes
            .get(contract_id)
            .cloned()
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        let result = profile.runtime.data_plane_mut().admit_public(envelope)?;
        if result != PublicAdmission::Duplicate {
            return Err(LoadHarnessError::Invariant);
        }
        profile.productive.duplicate_replays =
            checked_increment(profile.productive.duplicate_replays)?;
        Ok(result)
    }

    pub fn reject_aliased_state_update(
        &mut self,
        engine: Engine,
        contract_id: &'static str,
        next_admission_ns: u64,
    ) -> Result<(), LoadHarnessError> {
        let profile = self
            .profiles
            .get_mut(&engine)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        let previous = profile
            .last_envelopes
            .get(contract_id)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        if next_admission_ns <= previous.clocks.local_admission_ns {
            return Err(LoadHarnessError::NonMonotonicInput);
        }
        profile.productive.aliased_state_rejections =
            checked_increment(profile.productive.aliased_state_rejections)?;
        Err(LoadHarnessError::HeartbeatAlias)
    }

    pub fn snapshot(&self, engine: Engine) -> Result<ProfileLoadSnapshot, LoadHarnessError> {
        let profile = self
            .profiles
            .get(&engine)
            .ok_or(LoadHarnessError::UnknownProfileSource)?;
        Ok(ProfileLoadSnapshot {
            engine,
            engine_id: profile.runtime.profile().engine_id,
            productive: profile.productive.clone(),
            heartbeat_count: profile.heartbeat_count,
            health: profile.health,
        })
    }

    #[must_use]
    pub fn total_productive_calculations(&self) -> u64 {
        self.profiles
            .values()
            .map(|profile| profile.productive.calculations)
            .sum()
    }

    #[must_use]
    pub fn total_heartbeats(&self) -> u64 {
        self.profiles
            .values()
            .map(|profile| profile.heartbeat_count)
            .sum()
    }
}

fn bootstrap_profile(engine: Engine, base_cut_ns: u64) -> Result<ProfileHarness, LoadHarnessError> {
    let started = Instant::now();
    let mut runtime = ProductionProfileRuntime::new(engine)?;
    let contracts = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| contract.consumers.contains(&engine))
        .collect::<Vec<_>>();
    let public_count = contracts
        .iter()
        .filter(|contract| contract.delivery != DeliverySemantics::LosslessPrivate)
        .count();
    let spacing = BOOT_ADMISSION_SPAN_NS
        / u64::try_from(public_count.max(1)).map_err(|_| LoadHarnessError::Invariant)?;
    let mut source_versions = BTreeMap::new();
    let mut last_envelopes = BTreeMap::new();
    let mut public_admissions = 0_u64;
    let mut ordered_admissions = 0_u64;
    let mut latest_admissions = 0_u64;
    let mut public_index = 0_u64;
    let mut private_contract = None;
    for contract in contracts {
        if contract.delivery == DeliverySemantics::LosslessPrivate {
            if private_contract.replace(contract).is_some() {
                return Err(LoadHarnessError::Invariant);
            }
            continue;
        }
        let admission_ns = base_cut_ns
            .checked_sub(BOOT_ADMISSION_SPAN_NS)
            .and_then(|start| start.checked_add(public_index.saturating_mul(spacing)))
            .ok_or(LoadHarnessError::NonMonotonicInput)?;
        public_index = checked_increment(public_index)?;
        let envelope = generated_envelope(contract, 1, 1, admission_ns, true)?;
        let admission = runtime.data_plane_mut().admit_public(envelope.clone())?;
        public_admissions = checked_increment(public_admissions)?;
        match admission {
            PublicAdmission::AcceptedOrdered | PublicAdmission::RecoveredOrdered => {
                ordered_admissions = checked_increment(ordered_admissions)?;
            }
            PublicAdmission::AcceptedLatest | PublicAdmission::RecoveredLatest => {
                latest_admissions = checked_increment(latest_admissions)?;
            }
            PublicAdmission::Duplicate | PublicAdmission::IgnoredStale => {
                return Err(LoadHarnessError::Invariant);
            }
        }
        source_versions.insert(contract.id, 1);
        last_envelopes.insert(contract.id, envelope);
    }
    let private_contract = private_contract.ok_or(LoadHarnessError::Invariant)?;
    reconcile_private(&mut runtime, private_contract, base_cut_ns - 1_000)?;
    let cut = runtime.prepare_cut(base_cut_ns)?;
    let cut_digest = cut.digest;
    let actionable_age_ns = cut
        .oldest_mandatory_admission_ns
        .map_or(0, |oldest| base_cut_ns.saturating_sub(oldest));
    let evaluation = runtime.evaluate_and_commit(cut)?;
    if evaluation.readiness != IncreaseReadiness::Ready {
        return Err(LoadHarnessError::Invariant);
    }
    let account_id = format!("{ACCOUNT_ID}:{engine:?}");
    let mut lifecycle =
        ProductionLifecycleOwner::new(engine, account_id.clone(), SUBACCOUNT_ID, 100)?;
    let account_snapshot = AccountSnapshotPrimitive {
        snapshot_id: format!("load-bootstrap:{engine:?}"),
        account_id,
        subaccount_id: SUBACCOUNT_ID.to_owned(),
        generation: 1,
        admission_ns: base_cut_ns - 1,
        complete: true,
        exposure_centis: 0,
        cumulative_cash_micros: 0,
        cumulative_fees_micros: 0,
        lifecycle: None,
        open_orders: Vec::new(),
    };
    let decision = lifecycle.advance(LifecycleAdvanceInput {
        evaluation: evaluation.clone(),
        market: lifecycle_market(engine, evaluation.target_generation, base_cut_ns),
        snapshot: Some(account_snapshot),
        private_events: Vec::new(),
        optional_source: None,
        settlement_mode: SettlementMode::CatchUpOnly,
        contract_state: ContractState::Open,
        private_state: PrivateTruthState::Ready,
        implementation: ImplementationState::Active,
    })?;
    let calculation = calculation_digest(
        cut_digest,
        evaluation.forecast_digest,
        evaluation.candidate_digest,
        &decision.target.target_id,
        &decision.execution.selected.action_id,
    );
    let (last_source_sequence, last_source_admission_ns, last_payload_digest) = last_envelopes
        .values()
        .max_by_key(|envelope| envelope.clocks.local_admission_ns)
        .map(|envelope| {
            (
                envelope.sequence,
                envelope.clocks.local_admission_ns,
                envelope.payload_digest,
            )
        })
        .ok_or(LoadHarnessError::Invariant)?;
    let state_to_decision_ns =
        u64::try_from(started.elapsed().as_nanos()).map_err(|_| LoadHarnessError::Invariant)?;
    Ok(ProfileHarness {
        runtime,
        lifecycle,
        source_versions,
        last_envelopes,
        productive: ProductiveLoadTruth {
            public_admissions,
            ordered_admissions,
            latest_admissions,
            calculations: 1,
            targets_published: 1,
            actions_selected: 1,
            duplicate_replays: 0,
            aliased_state_rejections: 0,
            last_source_sequence,
            last_source_admission_ns,
            last_payload_digest,
            last_cut_digest: cut_digest,
            last_forecast_digest: evaluation.forecast_digest,
            last_candidate_digest: evaluation.candidate_digest,
            last_calculation_digest: calculation,
            last_target_id: decision.target.target_id,
            last_action_id: decision.execution.selected.action_id,
            last_action_kind: decision.execution.selected.kind,
            actionable_age_ns,
            last_state_to_decision_ns: state_to_decision_ns,
        },
        heartbeat_count: 0,
        health: HeartbeatTruth {
            sequence: 0,
            observed_ns: base_cut_ns,
            transport: TransportHealth::Up,
        },
    })
}

fn contract_for_profile(
    engine: Engine,
    contract_id: &'static str,
) -> Result<&'static SourceContract, LoadHarnessError> {
    SOURCE_CONTRACTS
        .iter()
        .find(|contract| {
            contract.id == contract_id
                && contract.consumers.contains(&engine)
                && contract.delivery != DeliverySemantics::LosslessPrivate
        })
        .ok_or(LoadHarnessError::UnknownProfileSource)
}

fn generated_envelope(
    contract: &'static SourceContract,
    version: u64,
    sequence: u64,
    admission_ns: u64,
    snapshot: bool,
) -> Result<SourceEnvelope<SharedPayload>, LoadHarnessError> {
    if version == 0
        || sequence == 0
        || admission_ns <= SOURCE_CLOCK_LEAD_NS
        || contract.kind == SourceKind::PrivateAccount
    {
        return Err(LoadHarnessError::NonMonotonicInput);
    }
    let frame = frame_for(contract, version, admission_ns)?;
    let bytes = frame.encode_for(contract.id)?;
    let payload = shared_payload(bytes);
    Ok(SourceEnvelope {
        contract_id: contract.id,
        instrument_id: format!("{}-load-instrument", contract.id),
        schema_version: u32::from(SOURCE_FRAME_SCHEMA_VERSION),
        connection_generation: 1,
        sequence,
        clocks: CausalClocks {
            source_event_ms: Some((frame.event_ns / 1_000_000) as i64),
            source_publication_ms: frame
                .publication_ns
                .map(|publication| (publication / 1_000_000) as i64),
            local_receive_ns: admission_ns - 2_000,
            local_retrieval_ns: admission_ns - 1_000,
            local_admission_ns: admission_ns,
        },
        payload_digest: shared_payload_digest(&payload),
        payload,
        snapshot,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    })
}

fn frame_for(
    contract: &SourceContract,
    version: u64,
    admission_ns: u64,
) -> Result<CanonicalSourceFrame, LoadHarnessError> {
    let phase = (version % 97) as f64 / 96.0;
    let signed = phase.mul_add(2.0, -1.0);
    let event_ns = admission_ns - SOURCE_CLOCK_LEAD_NS;
    let publication_ns = Some(event_ns + 1_000);
    let asset_price = match contract.asset {
        Asset::Btc | Asset::Sol => 100.0,
        Asset::Doge => 0.20,
    };
    let descriptor = || ContractDescriptor {
        generation: 1,
        instrument: format!("{}-LOAD-MARKET", contract.id),
        underlying: format!("{:?}", contract.asset),
        rule_digest: [engine_contract_byte(contract); 32],
        strike: asset_price,
        payout_dollars: 1.0,
        price_tick: 0.0001,
        quantity_increment: 0.01,
        opens_ns: 1,
        closes_ns: 10_000_000_000_000,
        settlement_ns: 10_060_000_000_000,
        active: true,
    };
    let observation = observation_for(contract, version, phase, signed, asset_price, descriptor);
    Ok(CanonicalSourceFrame {
        schema_version: SOURCE_FRAME_SCHEMA_VERSION,
        observation_id: format!("{}-load-observation-{version}", contract.id),
        event_ns,
        publication_ns,
        observation: observation?,
    })
}

fn observation_for<F>(
    contract: &SourceContract,
    version: u64,
    phase: f64,
    signed: f64,
    asset_price: f64,
    descriptor: F,
) -> Result<CanonicalObservation, LoadHarnessError>
where
    F: Fn() -> ContractDescriptor,
{
    Ok(match contract.kind {
        SourceKind::Discovery => CanonicalObservation::Discovery(DiscoveryFrame {
            catalog_generation: version,
            descriptor: descriptor(),
            mapped_probability: 0.55 + 0.02 * signed,
        }),
        SourceKind::Book => {
            let contract_book = contract.benchmark_role == BenchmarkRole::ContractTruth;
            let reference_price = if contract_book { 0.50 } else { asset_price };
            let midpoint = if contract_book {
                0.50 + 0.005 * signed
            } else {
                reference_price * (1.0 + 0.0001 * signed)
            };
            let half_spread = if contract_book {
                0.02
            } else {
                reference_price * 0.001
            };
            CanonicalObservation::Book(BookFrame {
                symbol: format!("{}-LOAD-BOOK", contract.id),
                reference_price,
                bid: midpoint - half_spread,
                ask: midpoint + half_spread,
                bid_quantity: 10.0 + phase,
                ask_quantity: 11.0 + phase,
                depth_imbalance: 0.10 + 0.05 * signed,
                signed_flow: 2.0 + signed,
                uncertainty: 0.001 + 0.0002 * phase,
                contract: contract_book.then(descriptor),
            })
        }
        SourceKind::Trade => CanonicalObservation::Trade(TradeFrame {
            symbol: format!("{}-LOAD-TRADE", contract.id),
            trade_id: format!("{}-trade-{version}", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            quantity: 1.0 + phase,
            aggressor: if version.is_multiple_of(2) {
                AggressorSide::Buy
            } else {
                AggressorSide::Sell
            },
        }),
        SourceKind::Reference => CanonicalObservation::Reference(ReferenceFrame {
            symbol: format!("{}-LOAD-REFERENCE", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            confidence: 0.001 + 0.0002 * phase,
            sample_slot: Some(((contract_ordinal(contract.id) + version) % 60) as u8),
            official: true,
        }),
        SourceKind::Oracle => CanonicalObservation::Oracle(OracleFrame {
            feed_id: format!("{}-load-feed", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            confidence: 0.001 + 0.0002 * phase,
            exponent: -8,
        }),
        SourceKind::Derivative => CanonicalObservation::Derivative(DerivativeFrame {
            symbol: format!("{}-LOAD-DERIVATIVE", contract.id),
            mark_price: asset_price * (1.0005 + 0.0002 * signed),
            index_price: asset_price,
            funding_rate: 0.0001 + 0.00005 * signed,
            open_interest: 10_000.0 + 100.0 * phase,
            liquidation_notional: 100.0 + 10.0 * phase,
            signed_flow: 5.0 + signed,
        }),
        SourceKind::Prediction => CanonicalObservation::Prediction(PredictionFrame {
            instrument: format!("{}-LOAD-PREDICTION", contract.id),
            probability_yes: 0.55 + 0.02 * signed,
            bid: 0.52 + 0.01 * signed,
            ask: 0.58 + 0.01 * signed,
            traded_quantity: 2.0 + phase,
        }),
        SourceKind::Basis => CanonicalObservation::Basis(BasisFrame {
            pair: format!("{}-LOAD-BASIS", contract.id),
            bid: 0.999 + 0.0002 * signed,
            ask: 1.001 + 0.0002 * signed,
            quantity: 1_000.0 + 100.0 * phase,
            confidence: 0.0002 + 0.0001 * phase,
        }),
        SourceKind::Rpc => CanonicalObservation::Rpc(RpcFrame {
            slot: 10_000 + version,
            parent_slot: 9_999 + version,
            commitment: RpcCommitment::Processed,
            value: 0.20 + 0.05 * phase,
            fork_probability: 0.05 + 0.01 * phase,
            conflict: false,
        }),
        SourceKind::Route => CanonicalObservation::Route(RouteFrame {
            route_id: format!("{}-load-route-{version}", contract.id),
            from_asset: "SOL".to_owned(),
            to_asset: "USD".to_owned(),
            exchange_rate: 1.02 + 0.005 * signed,
            reference_rate: 1.0,
            fee_fraction: 0.001 + 0.0001 * phase,
            latency_seconds: 0.01 + 0.002 * phase,
            failure_probability: 0.01 + 0.002 * phase,
            input_quantity: 1.0,
            output_quantity: 1.01 + 0.005 * phase,
            account_mask: 1_u64 << (version % 32),
        }),
        SourceKind::NativeState => CanonicalObservation::NativeState(NativeStateFrame {
            state_id: format!("{}-load-state", contract.id),
            value: 0.30 + 0.05 * signed,
            priority: 0.20 + 0.03 * phase,
            congestion: 0.10 + 0.02 * phase,
            leader_reliability: 0.80 - 0.03 * phase,
            conflict: false,
            quantity: 1.0 + phase,
        }),
        SourceKind::ExecutionOutcome => {
            CanonicalObservation::ExecutionOutcome(ExecutionOutcomeFrame {
                target_id: format!("{}-load-target-{version}", contract.id),
                action_id: format!("{}-load-action-{version}", contract.id),
                desired_quantity: 1.0 + phase,
                filled_quantity: 0.8 + 0.1 * phase,
                fee_dollars: 0.001 + 0.0002 * phase,
                realized_pnl_dollars: 0.01 + 0.002 * signed,
                decision_to_send_seconds: 0.005 + 0.001 * phase,
                send_to_ack_seconds: 0.010 + 0.002 * phase,
                success: true,
            })
        }
        SourceKind::PrivateAccount => return Err(LoadHarnessError::UnknownProfileSource),
    })
}

fn reconcile_private(
    runtime: &mut ProductionProfileRuntime,
    contract: &'static SourceContract,
    admission_ns: u64,
) -> Result<(), LoadHarnessError> {
    let payload = shared_payload(format!(
        "load-private-snapshot:{:?}",
        runtime.profile().engine
    ));
    let complete_sections = [
        PrivateSnapshotSection::Orders,
        PrivateSnapshotSection::Fills,
        PrivateSnapshotSection::Positions,
        PrivateSnapshotSection::Settlements,
    ]
    .into_iter()
    .map(|section| {
        (
            section,
            payload_digest(format!("load:{:?}:{section:?}", runtime.profile().engine).as_bytes()),
        )
    })
    .collect::<BTreeMap<_, _>>();
    let mut snapshot = AuthoritativePrivateSnapshot {
        contract_id: contract.id,
        account_id: format!("{ACCOUNT_ID}:{:?}", runtime.profile().engine),
        connection_generation: 1,
        last_sequence: 0,
        snapshot_version: 1,
        admission_ns,
        payload_digest: [0; 32],
        payload,
        complete_sections,
        account_consistent: true,
        open_increasing_order_ids: Vec::new(),
    };
    snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
    runtime.data_plane_mut().reconcile_private(snapshot)?;
    Ok(())
}

fn lifecycle_market(engine: Engine, version: u64, cut_ns: u64) -> LifecycleMarket {
    let byte = engine_byte(engine);
    LifecycleMarket {
        version,
        event_id: format!("load-book:{byte}:{version}"),
        market_ticker: format!("LOAD-{byte}"),
        rule_digest: [byte; 32],
        operator_limit_digest: [byte.wrapping_add(1); 32],
        admission_ns: cut_ns - 1,
        yes_ask_micros: 400_000,
        yes_bid_micros: 390_000,
        no_ask_micros: 400_000,
        no_bid_micros: 390_000,
        visible_depth_centis: 100,
        payout_micros: 1_000_000,
        entry_fee_micros: 1_000,
        future_exit_fee_micros: 1_000,
        unseen_slippage_per_contract_micros: 1_000,
        arrival_cost_per_contract_micros: 1_000,
        settlement_cost_micros: 1_000,
        cancel_remainder_per_contract_micros: 500,
        send_to_ack_q90_ns: 10_000,
        tif_timeout_ns: 10_000,
        measured_reconciliation_cost_micros: 1_000,
        measured_reconciliation_q90_ns: 10_000,
    }
}

fn record_public_admission(
    truth: &mut ProductiveLoadTruth,
    admission: PublicAdmission,
) -> Result<(), LoadHarnessError> {
    truth.public_admissions = checked_increment(truth.public_admissions)?;
    match admission {
        PublicAdmission::AcceptedLatest | PublicAdmission::RecoveredLatest => {
            truth.latest_admissions = checked_increment(truth.latest_admissions)?;
        }
        PublicAdmission::AcceptedOrdered | PublicAdmission::RecoveredOrdered => {
            truth.ordered_admissions = checked_increment(truth.ordered_admissions)?;
        }
        PublicAdmission::Duplicate | PublicAdmission::IgnoredStale => {
            return Err(LoadHarnessError::Invariant);
        }
    }
    Ok(())
}

fn calculation_digest(
    cut: PayloadDigest,
    forecast: PayloadDigest,
    candidate: PayloadDigest,
    target_id: &str,
    action_id: &str,
) -> PayloadDigest {
    let mut digest = Sha256::new();
    digest.update(cut);
    digest.update(forecast);
    digest.update(candidate);
    update_bytes(&mut digest, target_id.as_bytes());
    update_bytes(&mut digest, action_id.as_bytes());
    digest.finalize().into()
}

fn update_bytes(digest: &mut Sha256, bytes: &[u8]) {
    digest.update(bytes.len().to_be_bytes());
    digest.update(bytes);
}

fn checked_increment(value: u64) -> Result<u64, LoadHarnessError> {
    value.checked_add(1).ok_or(LoadHarnessError::Invariant)
}

const fn engine_byte(engine: Engine) -> u8 {
    match engine {
        Engine::BtcLatencyRescue => 1,
        Engine::BtcIncrementalState => 2,
        Engine::BtcDualClock => 3,
        Engine::BtcExecutionOwner => 4,
        Engine::BtcFamilyFusion => 5,
        Engine::BtcOddsCatchup => 6,
        Engine::BtcReferenceDislocation => 7,
        Engine::DogeLeanForecaster => 8,
        Engine::DogeAggressiveExtremum => 9,
        Engine::SolCorrectedTransfer => 10,
        Engine::SolHybridSlot => 11,
        Engine::SolLiquidityGraph => 12,
        Engine::SolFlowExhaustion => 13,
        Engine::SolOracleImitation => 14,
    }
}

fn engine_contract_byte(contract: &SourceContract) -> u8 {
    contract.id.bytes().fold(17_u8, u8::wrapping_add).max(1)
}

fn contract_ordinal(contract_id: &str) -> u64 {
    contract_id.bytes().fold(0_u64, |state, byte| {
        state.wrapping_mul(131).wrapping_add(u64::from(byte))
    })
}
