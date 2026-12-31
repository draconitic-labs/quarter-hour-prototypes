use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::settlement::FinalMinuteAccumulator;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesMetadata {
    pub series_ticker: String,
    pub product_code: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMetadata {
    pub event_ticker: String,
    pub series_ticker: String,
    pub title: String,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketMetadata {
    pub market_ticker: String,
    pub event_ticker: String,
    pub contract: ContractRecord,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverySnapshot {
    pub observed_at: DateTime<Utc>,
    pub series: Vec<SeriesMetadata>,
    pub events: Vec<EventMetadata>,
    pub markets: Vec<MarketMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredGenerations {
    pub current: ContractRecord,
    pub next: ContractRecord,
}

impl DiscoverySnapshot {
    pub fn bind_current_and_next(
        &self,
        expected_series: &str,
    ) -> Result<DiscoveredGenerations, DiscoveryError> {
        if !self
            .series
            .iter()
            .any(|series| series.series_ticker == expected_series)
        {
            return Err(DiscoveryError::SeriesMissing(expected_series.to_owned()));
        }

        let events: BTreeMap<&str, &EventMetadata> = self
            .events
            .iter()
            .filter(|event| event.series_ticker == expected_series)
            .map(|event| (event.event_ticker.as_str(), event))
            .collect();
        let mut joined: Vec<&ContractRecord> = self
            .markets
            .iter()
            .filter_map(|market| {
                let event = events.get(market.event_ticker.as_str())?;
                let contract = &market.contract;
                (contract.series_ticker == expected_series
                    && contract.event_ticker == event.event_ticker
                    && contract.market_ticker == market.market_ticker
                    && contract.lifecycle.open_time == event.open_time
                    && contract.lifecycle.close_time == event.close_time)
                    .then_some(contract)
            })
            .collect();
        joined.sort_by_key(|contract| contract.lifecycle.close_time);

        let current = joined
            .iter()
            .copied()
            .find(|contract| {
                contract.lifecycle.open_time <= self.observed_at
                    && self.observed_at < contract.lifecycle.close_time
            })
            .ok_or(DiscoveryError::CurrentMissing)?;
        let next = joined
            .iter()
            .copied()
            .find(|contract| contract.lifecycle.open_time >= current.lifecycle.close_time)
            .ok_or(DiscoveryError::NextMissing)?;
        if current.generation_id == next.generation_id
            || current.market_ticker == next.market_ticker
        {
            return Err(DiscoveryError::GenerationCollision);
        }
        Ok(DiscoveredGenerations {
            current: current.clone(),
            next: next.clone(),
        })
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DiscoveryError {
    #[error("expected series metadata is absent: {0}")]
    SeriesMissing(String),
    #[error("no current market joins exactly through series/event/market metadata")]
    CurrentMissing,
    #[error("no next market joins exactly through series/event/market metadata")]
    NextMissing,
    #[error("current and next market metadata resolve to the same generation")]
    GenerationCollision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRecord {
    pub generation_id: String,
    pub series_ticker: String,
    pub event_ticker: String,
    pub market_ticker: String,
    pub lifecycle: ContractLifecycle,
    pub rule: RuleIdentity,
    pub settlement_source: SettlementSource,
    pub opening_reference: OpeningReferenceBinding,
    pub comparison: ComparisonSemantics,
    pub tie_semantics: TieSemantics,
    pub rounding: RoundingSpecification,
    pub price_grid: PriceGrid,
    pub quantity_increment: Decimal,
    pub exchange: ExchangeMetadata,
    pub fees: FeeSchedule,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractLifecycle {
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub settlement_time: Option<DateTime<Utc>>,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleIdentity {
    pub exact_text: String,
    pub sha256: String,
    pub version: String,
}

impl RuleIdentity {
    pub fn from_exact_text(exact_text: impl Into<String>, version: impl Into<String>) -> Self {
        let exact_text = exact_text.into();
        Self {
            sha256: sha256_bytes(exact_text.as_bytes()),
            exact_text,
            version: version.into(),
        }
    }

    pub fn text_hash_matches(&self) -> bool {
        self.sha256 == sha256_bytes(self.exact_text.as_bytes())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementSource {
    pub identifier: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OpeningReferenceBinding {
    MarketTarget {
        value: Decimal,
        field_name: String,
    },
    VerifiedOfficialWindow {
        value: Decimal,
        window_start: DateTime<Utc>,
        window_end: DateTime<Utc>,
        evidence_hash: String,
    },
}

impl OpeningReferenceBinding {
    pub fn value(&self) -> Decimal {
        match self {
            Self::MarketTarget { value, .. } | Self::VerifiedOfficialWindow { value, .. } => *value,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonSemantics {
    GreaterThan,
    GreaterThanOrEqual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TieSemantics {
    YesWins,
    NoWins,
    Void,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundingMode {
    HalfUp,
    HalfEven,
    Down,
    Up,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoundingSpecification {
    pub precision_increment: Decimal,
    pub mode: RoundingMode,
    pub round_opening: bool,
    pub round_closing: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceConvention {
    Dollars,
    Cents,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceGrid {
    pub minimum: Decimal,
    pub maximum: Decimal,
    pub increment: Decimal,
    pub levels: Vec<Decimal>,
    pub convention: PriceConvention,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExchangeMetadata {
    pub venue: String,
    pub api_environment: String,
    pub market_status: String,
    pub captured_at: DateTime<Utc>,
    pub raw_metadata_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeSchedule {
    pub fee_type: String,
    pub multiplier: Decimal,
    pub effective_at: DateTime<Utc>,
    pub scheduled_changes: Vec<ScheduledFeeChange>,
    pub source_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledFeeChange {
    pub effective_at: DateTime<Utc>,
    pub fee_type: String,
    pub multiplier: Decimal,
    pub source_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentityDecision {
    Bound,
    Frozen(IdentityFreeze),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentityFreeze {
    SeriesMismatch { expected: String, observed: String },
    BenchmarkIdentifierMismatch { expected: String, observed: String },
    RuleHashMismatch { expected: String, observed: String },
    RuleTextHashMismatch { stored: String, computed: String },
    UnknownIdentifier,
}

pub struct ContractIdentityGuard {
    expected_series: String,
    expected_benchmark_identifier: String,
    expected_rule_hash: String,
}

impl ContractIdentityGuard {
    pub fn new(
        expected_series: impl Into<String>,
        expected_benchmark_identifier: impl Into<String>,
        expected_rule_hash: impl Into<String>,
    ) -> Self {
        Self {
            expected_series: expected_series.into(),
            expected_benchmark_identifier: expected_benchmark_identifier.into(),
            expected_rule_hash: expected_rule_hash.into(),
        }
    }

    pub fn evaluate(&self, contract: &ContractRecord) -> IdentityDecision {
        if contract.series_ticker.trim().is_empty()
            || contract.settlement_source.identifier.trim().is_empty()
            || contract.rule.sha256.trim().is_empty()
        {
            return IdentityDecision::Frozen(IdentityFreeze::UnknownIdentifier);
        }
        if contract.series_ticker != self.expected_series {
            return IdentityDecision::Frozen(IdentityFreeze::SeriesMismatch {
                expected: self.expected_series.clone(),
                observed: contract.series_ticker.clone(),
            });
        }
        if contract.settlement_source.identifier != self.expected_benchmark_identifier {
            return IdentityDecision::Frozen(IdentityFreeze::BenchmarkIdentifierMismatch {
                expected: self.expected_benchmark_identifier.clone(),
                observed: contract.settlement_source.identifier.clone(),
            });
        }
        let computed_rule_hash = sha256_bytes(contract.rule.exact_text.as_bytes());
        if contract.rule.sha256 != computed_rule_hash {
            return IdentityDecision::Frozen(IdentityFreeze::RuleTextHashMismatch {
                stored: contract.rule.sha256.clone(),
                computed: computed_rule_hash,
            });
        }
        if contract.rule.sha256 != self.expected_rule_hash {
            return IdentityDecision::Frozen(IdentityFreeze::RuleHashMismatch {
                expected: self.expected_rule_hash.clone(),
                observed: contract.rule.sha256.clone(),
            });
        }
        IdentityDecision::Bound
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRuntimeObservations {
    pub verified_opening_reference: Option<OpeningReferenceBinding>,
    pub generic_trailing_benchmark_average: Option<Decimal>,
}

impl ContractRuntimeObservations {
    pub fn observe_generic_trailing_average(&mut self, value: Decimal) {
        self.generic_trailing_benchmark_average = Some(value);
    }

    pub fn bind_rule_opening(&mut self, opening: OpeningReferenceBinding) {
        self.verified_opening_reference = Some(opening);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkMethodology {
    pub identifier: String,
    pub version: String,
    pub effective_date: String,
    pub depth_utilization: Decimal,
    pub error_threshold: Decimal,
    pub observation_interval_ms: u64,
    pub lag_limit_ms: u64,
    pub dynamic_spacing: bool,
    pub dynamic_cap: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConstituentRecord {
    pub venue: String,
    pub instrument: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedBenchmarkReplica {
    pub methodology: BenchmarkMethodology,
    pub constituents: Vec<ConstituentRecord>,
    pub methodology_sha256: String,
    pub constituent_registry_sha256: String,
}

impl VersionedBenchmarkReplica {
    pub fn new(
        methodology: BenchmarkMethodology,
        mut constituents: Vec<ConstituentRecord>,
    ) -> Result<Self, serde_json::Error> {
        constituents.sort_by(|left, right| {
            (&left.venue, &left.instrument).cmp(&(&right.venue, &right.instrument))
        });
        let methodology_sha256 = sha256_json(&methodology)?;
        let constituent_registry_sha256 = sha256_json(&constituents)?;
        Ok(Self {
            methodology,
            constituents,
            methodology_sha256,
            constituent_registry_sha256,
        })
    }

    pub fn state_id(&self) -> String {
        format!(
            "{}:{}",
            self.methodology_sha256, self.constituent_registry_sha256
        )
    }
}

fn sha256_json<T: Serialize>(value: &T) -> Result<String, serde_json::Error> {
    let encoded = serde_json::to_vec(value)?;
    Ok(sha256_bytes(&encoded))
}

fn sha256_bytes(value: &[u8]) -> String {
    let digest = Sha256::digest(value);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationAccountTruth {
    pub market_ticker: String,
    pub signed_position: Option<Decimal>,
    pub open_order_ids: Vec<String>,
    pub fill_ids: Vec<String>,
    pub authoritative: bool,
    pub reconciled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveGenerationState {
    pub contract: ContractRecord,
    pub book_generation: Option<String>,
    pub target_generation: Option<String>,
    pub accumulator: FinalMinuteAccumulator,
    pub account: GenerationAccountTruth,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationRuntimeStore {
    pub active: Option<ActiveGenerationState>,
    pub predecessor_account_truth: BTreeMap<String, GenerationAccountTruth>,
}

impl GenerationRuntimeStore {
    pub fn activate(
        &mut self,
        contract: ContractRecord,
    ) -> Result<ActivationOutcome, ActivationError> {
        if let Some(current) = self.active.as_mut() {
            if current.contract.generation_id == contract.generation_id {
                if !same_immutable_contract(&current.contract, &contract) {
                    return Err(ActivationError::GenerationMetadataConflict {
                        generation_id: contract.generation_id,
                    });
                }
                if current.contract == contract {
                    return Ok(ActivationOutcome::Unchanged);
                }
                current.contract = contract;
                return Ok(ActivationOutcome::MetadataUpdated);
            }
        }
        let previous_generation = self
            .active
            .as_ref()
            .map(|active| active.contract.generation_id.clone());
        if let Some(previous) = self.active.take() {
            self.predecessor_account_truth
                .insert(previous.contract.generation_id, previous.account);
        }
        let market_ticker = contract.market_ticker.clone();
        let close_time = contract.lifecycle.close_time;
        self.active = Some(ActiveGenerationState {
            contract,
            book_generation: None,
            target_generation: None,
            accumulator: FinalMinuteAccumulator::for_market(close_time),
            account: GenerationAccountTruth {
                market_ticker,
                signed_position: None,
                open_order_ids: Vec::new(),
                fill_ids: Vec::new(),
                authoritative: false,
                reconciled: false,
            },
        });
        Ok(match previous_generation {
            Some(from_generation) => ActivationOutcome::RolledOver { from_generation },
            None => ActivationOutcome::Initialized,
        })
    }

    pub fn reconcile_predecessor(&mut self, generation_id: &str) -> Option<GenerationAccountTruth> {
        let mut truth = self.predecessor_account_truth.remove(generation_id)?;
        truth.reconciled = true;
        Some(truth)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationOutcome {
    Initialized,
    Unchanged,
    MetadataUpdated,
    RolledOver { from_generation: String },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivationError {
    #[error("immutable contract metadata conflicts within generation {generation_id}")]
    GenerationMetadataConflict { generation_id: String },
}

fn same_immutable_contract(left: &ContractRecord, right: &ContractRecord) -> bool {
    left.generation_id == right.generation_id
        && left.series_ticker == right.series_ticker
        && left.event_ticker == right.event_ticker
        && left.market_ticker == right.market_ticker
        && left.lifecycle.open_time == right.lifecycle.open_time
        && left.lifecycle.close_time == right.lifecycle.close_time
        && left.rule == right.rule
        && left.settlement_source == right.settlement_source
        && left.opening_reference == right.opening_reference
        && left.comparison == right.comparison
        && left.tie_semantics == right.tie_semantics
        && left.rounding == right.rounding
        && left.price_grid == right.price_grid
        && left.quantity_increment == right.quantity_increment
}
