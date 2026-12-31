//! Canonical typed payloads passed from source-specific protocol adapters into a
//! profile-owned data plane.
//!
//! Protocol adapters remain responsible for exchange-specific parsing and
//! sequence recovery.  This module is the narrow, bounded boundary after that
//! work: a payload has one declared semantic kind, explicit units, and enough
//! structure for the production strategy adapters to construct their frozen
//! primitives.  Unknown JSON and kind/schema mismatches fail closed.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::contracts::{SourceKind, contract_by_id};
use crate::data_plane::MAX_PUBLIC_PAYLOAD_BYTES;

pub const SOURCE_FRAME_SCHEMA_VERSION: u16 = 1;
pub const MAX_FRAME_ID_BYTES: usize = 512;
pub const MAX_FRAME_SYMBOL_BYTES: usize = 128;
pub const MAX_ROUTE_ID_BYTES: usize = 256;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalSourceFrame {
    pub schema_version: u16,
    pub observation_id: String,
    pub event_ns: u64,
    pub publication_ns: Option<u64>,
    pub observation: CanonicalObservation,
}

impl CanonicalSourceFrame {
    pub fn validate_for(&self, contract_id: &str) -> Result<(), SourceFrameError> {
        let contract = contract_by_id(contract_id)
            .ok_or_else(|| SourceFrameError::UnknownContract(contract_id.to_owned()))?;
        if contract.kind == SourceKind::PrivateAccount {
            return Err(SourceFrameError::PrivatePayloadForbidden);
        }
        if self.schema_version != SOURCE_FRAME_SCHEMA_VERSION {
            return Err(SourceFrameError::UnsupportedSchema(self.schema_version));
        }
        if self.observation_id.is_empty() || self.observation_id.len() > MAX_FRAME_ID_BYTES {
            return Err(SourceFrameError::InvalidIdentity);
        }
        if self
            .publication_ns
            .is_some_and(|publication| publication < self.event_ns)
        {
            return Err(SourceFrameError::ClockOrder);
        }
        let actual = self.observation.kind();
        if actual != contract.kind {
            return Err(SourceFrameError::KindMismatch {
                contract_id: contract.id,
                expected: contract.kind,
                actual,
            });
        }
        self.observation.validate()
    }

    pub fn encode_for(&self, contract_id: &str) -> Result<Vec<u8>, SourceFrameError> {
        self.validate_for(contract_id)?;
        let bytes = serde_json::to_vec(self).map_err(SourceFrameError::Json)?;
        if bytes.len() > MAX_PUBLIC_PAYLOAD_BYTES {
            return Err(SourceFrameError::PayloadTooLarge(bytes.len()));
        }
        Ok(bytes)
    }

    pub fn decode_for(contract_id: &str, bytes: &[u8]) -> Result<Self, SourceFrameError> {
        if bytes.len() > MAX_PUBLIC_PAYLOAD_BYTES {
            return Err(SourceFrameError::PayloadTooLarge(bytes.len()));
        }
        let frame: Self = serde_json::from_slice(bytes).map_err(SourceFrameError::Json)?;
        frame.validate_for(contract_id)?;
        Ok(frame)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum CanonicalObservation {
    Discovery(DiscoveryFrame),
    Book(BookFrame),
    Trade(TradeFrame),
    Reference(ReferenceFrame),
    Oracle(OracleFrame),
    Derivative(DerivativeFrame),
    Prediction(PredictionFrame),
    Basis(BasisFrame),
    Rpc(RpcFrame),
    Route(RouteFrame),
    NativeState(NativeStateFrame),
    ExecutionOutcome(ExecutionOutcomeFrame),
}

impl CanonicalObservation {
    #[must_use]
    pub const fn kind(&self) -> SourceKind {
        match self {
            Self::Discovery(_) => SourceKind::Discovery,
            Self::Book(_) => SourceKind::Book,
            Self::Trade(_) => SourceKind::Trade,
            Self::Reference(_) => SourceKind::Reference,
            Self::Oracle(_) => SourceKind::Oracle,
            Self::Derivative(_) => SourceKind::Derivative,
            Self::Prediction(_) => SourceKind::Prediction,
            Self::Basis(_) => SourceKind::Basis,
            Self::Rpc(_) => SourceKind::Rpc,
            Self::Route(_) => SourceKind::Route,
            Self::NativeState(_) => SourceKind::NativeState,
            Self::ExecutionOutcome(_) => SourceKind::ExecutionOutcome,
        }
    }

    fn validate(&self) -> Result<(), SourceFrameError> {
        match self {
            Self::Discovery(value) => value.validate(),
            Self::Book(value) => value.validate(),
            Self::Trade(value) => value.validate(),
            Self::Reference(value) => value.validate(),
            Self::Oracle(value) => value.validate(),
            Self::Derivative(value) => value.validate(),
            Self::Prediction(value) => value.validate(),
            Self::Basis(value) => value.validate(),
            Self::Rpc(value) => value.validate(),
            Self::Route(value) => value.validate(),
            Self::NativeState(value) => value.validate(),
            Self::ExecutionOutcome(value) => value.validate(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContractDescriptor {
    pub generation: u64,
    pub instrument: String,
    pub underlying: String,
    pub rule_digest: [u8; 32],
    pub strike: f64,
    pub payout_dollars: f64,
    pub price_tick: f64,
    pub quantity_increment: f64,
    pub opens_ns: u64,
    pub closes_ns: u64,
    pub settlement_ns: u64,
    pub active: bool,
}

impl ContractDescriptor {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.instrument)?;
        validate_symbol(&self.underlying)?;
        finite(&[
            self.strike,
            self.payout_dollars,
            self.price_tick,
            self.quantity_increment,
        ])?;
        if self.generation == 0
            || self.rule_digest == [0; 32]
            || self.payout_dollars <= 0.0
            || self.price_tick <= 0.0
            || self.quantity_increment <= 0.0
            || self.opens_ns > self.closes_ns
            || self.closes_ns > self.settlement_ns
        {
            return Err(SourceFrameError::InvalidDomain("contract descriptor"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryFrame {
    pub catalog_generation: u64,
    pub descriptor: ContractDescriptor,
    pub mapped_probability: f64,
}

impl DiscoveryFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        self.descriptor.validate()?;
        probability(self.mapped_probability)?;
        if self.catalog_generation == 0 {
            return Err(SourceFrameError::InvalidDomain("catalog generation"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BookFrame {
    pub symbol: String,
    pub reference_price: f64,
    pub bid: f64,
    pub ask: f64,
    pub bid_quantity: f64,
    pub ask_quantity: f64,
    pub depth_imbalance: f64,
    pub signed_flow: f64,
    pub uncertainty: f64,
    pub contract: Option<ContractDescriptor>,
}

impl BookFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.symbol)?;
        finite(&[
            self.reference_price,
            self.bid,
            self.ask,
            self.bid_quantity,
            self.ask_quantity,
            self.depth_imbalance,
            self.signed_flow,
            self.uncertainty,
        ])?;
        if self.reference_price <= 0.0
            || self.bid <= 0.0
            || self.ask < self.bid
            || self.bid_quantity < 0.0
            || self.ask_quantity < 0.0
            || !(-1.0..=1.0).contains(&self.depth_imbalance)
            || self.uncertainty < 0.0
        {
            return Err(SourceFrameError::InvalidDomain("book"));
        }
        if let Some(contract) = &self.contract {
            contract.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggressorSide {
    Buy,
    Sell,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradeFrame {
    pub symbol: String,
    pub trade_id: String,
    pub price: f64,
    pub quantity: f64,
    pub aggressor: AggressorSide,
}

impl TradeFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.symbol)?;
        validate_identity(&self.trade_id)?;
        finite(&[self.price, self.quantity])?;
        if self.price <= 0.0 || self.quantity <= 0.0 {
            return Err(SourceFrameError::InvalidDomain("trade"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceFrame {
    pub symbol: String,
    pub price: f64,
    pub confidence: f64,
    pub sample_slot: Option<u8>,
    pub official: bool,
}

impl ReferenceFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.symbol)?;
        finite(&[self.price, self.confidence])?;
        if self.price <= 0.0
            || self.confidence < 0.0
            || self.sample_slot.is_some_and(|slot| slot >= 60)
        {
            return Err(SourceFrameError::InvalidDomain("reference"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OracleFrame {
    pub feed_id: String,
    pub price: f64,
    pub confidence: f64,
    pub exponent: i32,
}

impl OracleFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_identity(&self.feed_id)?;
        finite(&[self.price, self.confidence])?;
        if self.price <= 0.0 || self.confidence < 0.0 || !(-18..=18).contains(&self.exponent) {
            return Err(SourceFrameError::InvalidDomain("oracle"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DerivativeFrame {
    pub symbol: String,
    pub mark_price: f64,
    pub index_price: f64,
    pub funding_rate: f64,
    pub open_interest: f64,
    pub liquidation_notional: f64,
    pub signed_flow: f64,
}

impl DerivativeFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.symbol)?;
        finite(&[
            self.mark_price,
            self.index_price,
            self.funding_rate,
            self.open_interest,
            self.liquidation_notional,
            self.signed_flow,
        ])?;
        if self.mark_price <= 0.0
            || self.index_price <= 0.0
            || self.open_interest < 0.0
            || self.liquidation_notional < 0.0
        {
            return Err(SourceFrameError::InvalidDomain("derivative"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredictionFrame {
    pub instrument: String,
    pub probability_yes: f64,
    pub bid: f64,
    pub ask: f64,
    pub traded_quantity: f64,
}

impl PredictionFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.instrument)?;
        probability(self.probability_yes)?;
        probability(self.bid)?;
        probability(self.ask)?;
        finite(&[self.traded_quantity])?;
        if self.ask < self.bid || self.traded_quantity < 0.0 {
            return Err(SourceFrameError::InvalidDomain("prediction"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BasisFrame {
    pub pair: String,
    pub bid: f64,
    pub ask: f64,
    pub quantity: f64,
    pub confidence: f64,
}

impl BasisFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_symbol(&self.pair)?;
        finite(&[self.bid, self.ask, self.quantity, self.confidence])?;
        if self.bid <= 0.0 || self.ask < self.bid || self.quantity < 0.0 || self.confidence < 0.0 {
            return Err(SourceFrameError::InvalidDomain("basis"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcCommitment {
    Processed,
    Confirmed,
    Finalized,
    Rooted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcFrame {
    pub slot: u64,
    pub parent_slot: u64,
    pub commitment: RpcCommitment,
    pub value: f64,
    pub fork_probability: f64,
    pub conflict: bool,
}

impl RpcFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        finite(&[self.value, self.fork_probability])?;
        probability(self.fork_probability)?;
        if self.slot == 0 || self.parent_slot >= self.slot {
            return Err(SourceFrameError::InvalidDomain("rpc"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteFrame {
    pub route_id: String,
    pub from_asset: String,
    pub to_asset: String,
    pub exchange_rate: f64,
    pub reference_rate: f64,
    pub fee_fraction: f64,
    pub latency_seconds: f64,
    pub failure_probability: f64,
    pub input_quantity: f64,
    pub output_quantity: f64,
    pub account_mask: u64,
}

impl RouteFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        if self.route_id.is_empty() || self.route_id.len() > MAX_ROUTE_ID_BYTES {
            return Err(SourceFrameError::InvalidIdentity);
        }
        validate_symbol(&self.from_asset)?;
        validate_symbol(&self.to_asset)?;
        finite(&[
            self.exchange_rate,
            self.reference_rate,
            self.fee_fraction,
            self.latency_seconds,
            self.failure_probability,
            self.input_quantity,
            self.output_quantity,
        ])?;
        probability(self.failure_probability)?;
        if self.exchange_rate <= 0.0
            || self.reference_rate <= 0.0
            || !(0.0..1.0).contains(&self.fee_fraction)
            || self.latency_seconds < 0.0
            || self.input_quantity <= 0.0
            || self.output_quantity < 0.0
            || self.account_mask == 0
        {
            return Err(SourceFrameError::InvalidDomain("route"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeStateFrame {
    pub state_id: String,
    pub value: f64,
    pub priority: f64,
    pub congestion: f64,
    pub leader_reliability: f64,
    pub conflict: bool,
    pub quantity: f64,
}

impl NativeStateFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_identity(&self.state_id)?;
        finite(&[
            self.value,
            self.priority,
            self.congestion,
            self.leader_reliability,
            self.quantity,
        ])?;
        probability(self.leader_reliability)?;
        if self.priority < 0.0 || self.congestion < 0.0 || self.quantity < 0.0 {
            return Err(SourceFrameError::InvalidDomain("native state"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionOutcomeFrame {
    pub target_id: String,
    pub action_id: String,
    pub desired_quantity: f64,
    pub filled_quantity: f64,
    pub fee_dollars: f64,
    pub realized_pnl_dollars: f64,
    pub decision_to_send_seconds: f64,
    pub send_to_ack_seconds: f64,
    pub success: bool,
}

impl ExecutionOutcomeFrame {
    fn validate(&self) -> Result<(), SourceFrameError> {
        validate_identity(&self.target_id)?;
        validate_identity(&self.action_id)?;
        finite(&[
            self.desired_quantity,
            self.filled_quantity,
            self.fee_dollars,
            self.realized_pnl_dollars,
            self.decision_to_send_seconds,
            self.send_to_ack_seconds,
        ])?;
        if self.desired_quantity < 0.0
            || self.filled_quantity < 0.0
            || self.filled_quantity > self.desired_quantity
            || self.decision_to_send_seconds < 0.0
            || self.send_to_ack_seconds < 0.0
        {
            return Err(SourceFrameError::InvalidDomain("execution outcome"));
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum SourceFrameError {
    #[error("unknown source contract: {0}")]
    UnknownContract(String),
    #[error("private account truth cannot travel through the public source-frame boundary")]
    PrivatePayloadForbidden,
    #[error("unsupported canonical source-frame schema version {0}")]
    UnsupportedSchema(u16),
    #[error("source frame identity is empty or exceeds its bound")]
    InvalidIdentity,
    #[error("source publication clock precedes its event clock")]
    ClockOrder,
    #[error("source frame kind mismatch for {contract_id}: expected {expected:?}, got {actual:?}")]
    KindMismatch {
        contract_id: &'static str,
        expected: SourceKind,
        actual: SourceKind,
    },
    #[error("source frame contains a non-finite value")]
    NonFinite,
    #[error("source frame has an invalid {0} domain")]
    InvalidDomain(&'static str),
    #[error("canonical source payload is {0} bytes and exceeds the public payload bound")]
    PayloadTooLarge(usize),
    #[error("canonical source frame JSON is invalid: {0}")]
    Json(serde_json::Error),
}

fn validate_identity(value: &str) -> Result<(), SourceFrameError> {
    if value.is_empty() || value.len() > MAX_FRAME_ID_BYTES {
        return Err(SourceFrameError::InvalidIdentity);
    }
    Ok(())
}

fn validate_symbol(value: &str) -> Result<(), SourceFrameError> {
    if value.is_empty() || value.len() > MAX_FRAME_SYMBOL_BYTES {
        return Err(SourceFrameError::InvalidIdentity);
    }
    Ok(())
}

fn finite(values: &[f64]) -> Result<(), SourceFrameError> {
    if values.iter().all(|value| value.is_finite()) {
        Ok(())
    } else {
        Err(SourceFrameError::NonFinite)
    }
}

fn probability(value: f64) -> Result<(), SourceFrameError> {
    finite(&[value])?;
    if (0.0..=1.0).contains(&value) {
        Ok(())
    } else {
        Err(SourceFrameError::InvalidDomain("probability"))
    }
}
