use std::sync::{Arc, RwLock};

use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    causal_event::{
        CausalEnvelope, CausalEventType, Continuity, ContinuityState as CausalContinuity,
        Provenance, SequenceTracker,
    },
    clock::ReceiveStamp,
    config::SourceConfig,
    domain::{ContinuityState, EventMetadata, NormalizedEvent, NormalizedEventKind},
    ingest::{
        providers::{
            parse_bitstamp, parse_cf_benchmark, parse_coinbase, parse_hyperliquid,
            parse_hyperliquid_metadata, parse_kalshi_book, parse_kalshi_fill, parse_kalshi_market,
            parse_kalshi_own_order, parse_kalshi_position, parse_kalshi_ticker, parse_kalshi_trade,
            parse_kraken, ParseError, ParsedFrame,
        },
        IngestPayload,
    },
};

pub const PHASE2_PARSER_VERSION: &str = "phase2-v1";

/// An exact identity binding shared by source-owned lanes. Kalshi market lanes
/// remain unbound until discovery publishes the exact market generation.
#[derive(Debug, Clone, Default)]
pub struct IdentityBinding(Arc<RwLock<Option<String>>>);

impl IdentityBinding {
    pub fn bound(identity: impl Into<String>) -> Self {
        Self(Arc::new(RwLock::new(Some(identity.into()))))
    }

    pub fn bind_exact(&self, identity: impl Into<String>) -> Result<(), IngressError> {
        let identity = identity.into();
        if identity.trim().is_empty() {
            return Err(IngressError::IdentityUnbound);
        }
        *self.0.write().map_err(|_| IngressError::IdentityLock)? = Some(identity);
        Ok(())
    }

    fn get(&self) -> Result<String, IngressError> {
        self.0
            .read()
            .map_err(|_| IngressError::IdentityLock)?
            .clone()
            .ok_or(IngressError::IdentityUnbound)
    }
}

/// Provider parsing and continuity state owned by exactly one runtime source
/// lane. Raw JSON never leaves this object.
pub struct SourceOwnedIngress {
    source: Arc<SourceConfig>,
    identity: IdentityBinding,
    connection_generation: u64,
    connection_id: String,
    sequence: SequenceTracker,
    snapshot_valid: bool,
    last_update_id: Option<String>,
    discovered_market_ticker: Option<String>,
}

impl SourceOwnedIngress {
    pub fn new(source: Arc<SourceConfig>, identity: IdentityBinding) -> Result<Self, IngressError> {
        ensure_supported_profile(&source.normalization_profile)?;
        Ok(Self {
            connection_id: Uuid::new_v4().to_string(),
            source,
            identity,
            connection_generation: 1,
            sequence: SequenceTracker::default(),
            snapshot_valid: false,
            last_update_id: None,
            discovered_market_ticker: None,
        })
    }

    pub fn parse(
        &mut self,
        raw: Value,
        receipt: ReceiveStamp,
    ) -> Result<Vec<NormalizedEvent>, IngressError> {
        let raw_bytes = serde_json::to_vec(&raw).map_err(IngressError::RawSerialization)?;
        let raw_frame_sha256 = hex_sha256(&raw_bytes);
        let expected = if self.source.normalization_profile == "kalshi_market"
            && raw.get("type").and_then(Value::as_str) == Some("market_lifecycle_v2")
        {
            self.discovered_market_ticker
                .clone()
                .ok_or(IngressError::IdentityUnbound)?
        } else {
            self.identity.get()?
        };
        let frame = parse_profile(&self.source.normalization_profile, raw, &expected)?;
        let continuity = self.apply_continuity(&frame);
        if let Some(IngestPayload::MarketDiscovery { market_ticker, .. }) = frame.payloads.first() {
            self.discovered_market_ticker = Some(market_ticker.clone());
        }

        frame
            .payloads
            .into_iter()
            .map(|payload| {
                let event_id = Uuid::new_v4();
                let envelope = CausalEnvelope {
                    event_id: event_id.to_string(),
                    source_id: self.source.id.clone(),
                    instrument: payload_instrument(&payload),
                    connection_generation: self.connection_generation,
                    provider_time: frame.provider_time,
                    exchange_time: frame.exchange_time,
                    local_receive_wall: receipt.wall_time,
                    local_receive_monotonic_ns: receipt.monotonic_ns,
                    sequence: frame.sequence,
                    update_id: frame.update_id.clone(),
                    parser_version: PHASE2_PARSER_VERSION.into(),
                    schema_version: 1,
                    event_type: payload_event_type(&payload),
                    continuity: continuity.clone(),
                    provenance: Provenance {
                        raw_frame_sha256: raw_frame_sha256.clone(),
                        parent_event_ids: Vec::new(),
                        parent_available_monotonic_ns: Vec::new(),
                        derived_compute_ns: 0,
                    },
                    payload,
                };
                envelope
                    .validate_causal_availability()
                    .map_err(IngressError::InvalidEnvelope)?;
                Ok(NormalizedEvent {
                    metadata: EventMetadata {
                        event_id,
                        source_id: self.source.id.clone(),
                        connection_id: self.connection_id.clone(),
                        priority: self.source.priority,
                        roles: self.source.roles.clone(),
                        source_time: envelope.provider_time,
                        exchange_time: envelope.exchange_time,
                        receive_time: receipt.wall_time,
                        receive_unix_ns: receipt.wall_time_unix_ns,
                        monotonic_ns: receipt.monotonic_ns,
                        sequence: envelope.sequence,
                        continuity: domain_continuity(envelope.continuity.state),
                        queue_age_ms: 0,
                        parents: Vec::new(),
                        schema_version: envelope.schema_version,
                    },
                    kind: NormalizedEventKind::CausalIngress(envelope),
                })
            })
            .collect()
    }

    pub fn recover(&mut self) -> Continuity {
        self.connection_generation = self.connection_generation.saturating_add(1);
        self.connection_id = Uuid::new_v4().to_string();
        self.snapshot_valid = false;
        self.last_update_id = None;
        self.sequence.recovering()
    }

    fn apply_continuity(&mut self, frame: &ParsedFrame) -> Continuity {
        let is_snapshot = frame.payloads.iter().any(|payload| {
            matches!(
                payload,
                IngestPayload::BookSnapshot { .. } | IngestPayload::MarketDiscovery { .. }
            )
        });
        let is_update = frame
            .payloads
            .iter()
            .any(|payload| matches!(payload, IngestPayload::BookDelta { .. }));

        if is_snapshot {
            let was_valid = self.snapshot_valid;
            self.snapshot_valid = true;
            let duplicate = frame.update_id.is_some() && frame.update_id == self.last_update_id;
            self.last_update_id = frame.update_id.clone();
            if duplicate {
                return continuity_without_sequence(CausalContinuity::Duplicate);
            }
            if let Some(sequence) = frame.sequence {
                return if was_valid
                    && matches!(
                        self.source.normalization_profile.as_str(),
                        "kalshi_book" | "kraken_depth"
                    ) {
                    self.sequence.update(sequence)
                } else {
                    self.sequence.snapshot(sequence)
                };
            }
            if self.source.normalization_profile == "bitstamp_depth" {
                if let Some(sequence) = frame
                    .update_id
                    .as_deref()
                    .and_then(|value| value.parse::<u64>().ok())
                {
                    return if was_valid {
                        self.sequence.update(sequence)
                    } else {
                        self.sequence.snapshot(sequence)
                    };
                }
            }
            return continuous_without_sequence();
        }

        if is_update && !self.snapshot_valid {
            return continuity_without_sequence(CausalContinuity::InvalidUntilSnapshot);
        }

        if let Some(sequence) = frame.sequence {
            return if self.sequence.last_sequence().is_none() && !is_update {
                self.sequence.snapshot(sequence)
            } else {
                self.sequence.update(sequence)
            };
        }

        if frame.update_id.is_some() && frame.update_id == self.last_update_id {
            return continuity_without_sequence(CausalContinuity::Duplicate);
        }
        self.last_update_id = frame.update_id.clone();
        continuous_without_sequence()
    }
}

fn parse_profile(profile: &str, raw: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    match profile {
        "kalshi_market" => parse_kalshi_market(raw, expected),
        "kalshi_ticker" => parse_kalshi_ticker(raw, expected),
        "kalshi_book" => parse_kalshi_book(raw, expected),
        "kalshi_trade" => parse_kalshi_trade(raw, expected),
        "kalshi_own_order" => parse_kalshi_own_order(raw, expected),
        "kalshi_fill" => parse_kalshi_fill(raw, expected),
        "kalshi_position" => parse_kalshi_position(raw, expected, false),
        "kalshi_position_reconciliation" => parse_kalshi_position(raw, expected, true),
        "kalshi_cfbenchmarks_value" => parse_cf_benchmark(raw, expected),
        "hyperliquid_market" => parse_hyperliquid(raw, expected),
        "hyperliquid_info" => parse_hyperliquid_metadata(raw, expected),
        "bitstamp_depth" => parse_bitstamp(raw, expected),
        "coinbase_depth" => parse_coinbase(raw, expected),
        "kraken_depth" => parse_kraken(raw, expected),
        _ => unreachable!("profile support checked at construction"),
    }
}

fn ensure_supported_profile(profile: &str) -> Result<(), IngressError> {
    match profile {
        "kalshi_market"
        | "kalshi_ticker"
        | "kalshi_book"
        | "kalshi_trade"
        | "kalshi_own_order"
        | "kalshi_fill"
        | "kalshi_position"
        | "kalshi_position_reconciliation"
        | "kalshi_cfbenchmarks_value"
        | "hyperliquid_market"
        | "hyperliquid_info"
        | "bitstamp_depth"
        | "coinbase_depth"
        | "kraken_depth" => Ok(()),
        other => Err(IngressError::UnsupportedProfile(other.into())),
    }
}

fn payload_instrument(payload: &IngestPayload) -> String {
    match payload {
        IngestPayload::MarketDiscovery { series_ticker, .. } => series_ticker.clone(),
        IngestPayload::Lifecycle { market_ticker, .. }
        | IngestPayload::OwnOrder { market_ticker, .. }
        | IngestPayload::Fill { market_ticker, .. }
        | IngestPayload::Position { market_ticker, .. } => market_ticker.clone(),
        IngestPayload::BookSnapshot { instrument, .. }
        | IngestPayload::BookDelta { instrument, .. }
        | IngestPayload::Ticker { instrument, .. }
        | IngestPayload::Trade { instrument, .. }
        | IngestPayload::NativeContext { instrument, .. } => instrument.clone(),
        IngestPayload::Benchmark { product_id, .. } => product_id.clone(),
        IngestPayload::InstrumentMapping { instrument, .. } => instrument.clone(),
    }
}

fn payload_event_type(payload: &IngestPayload) -> CausalEventType {
    match payload {
        IngestPayload::MarketDiscovery { .. } => CausalEventType::Discovery,
        IngestPayload::Lifecycle { .. } => CausalEventType::Lifecycle,
        IngestPayload::BookSnapshot { .. } => CausalEventType::BookSnapshot,
        IngestPayload::BookDelta { .. } => CausalEventType::BookDelta,
        IngestPayload::Ticker { .. } => CausalEventType::Ticker,
        IngestPayload::Trade { .. } => CausalEventType::Trade,
        IngestPayload::Benchmark { .. } => CausalEventType::Benchmark,
        IngestPayload::OwnOrder { .. } => CausalEventType::OwnOrder,
        IngestPayload::Fill { .. } => CausalEventType::Fill,
        IngestPayload::Position {
            reconciliation: true,
            ..
        } => CausalEventType::Reconciliation,
        IngestPayload::Position {
            reconciliation: false,
            ..
        } => CausalEventType::Position,
        IngestPayload::NativeContext { .. } => CausalEventType::AssetContext,
        IngestPayload::InstrumentMapping { .. } => CausalEventType::Discovery,
    }
}

fn continuous_without_sequence() -> Continuity {
    continuity_without_sequence(CausalContinuity::Continuous)
}

fn continuity_without_sequence(state: CausalContinuity) -> Continuity {
    Continuity {
        state,
        expected_next_sequence: None,
        observed_sequence: None,
        skipped_versions: 0,
    }
}

fn domain_continuity(state: CausalContinuity) -> ContinuityState {
    match state {
        CausalContinuity::Continuous | CausalContinuity::Duplicate => ContinuityState::Continuous,
        CausalContinuity::Gap => ContinuityState::GapDetected,
        CausalContinuity::Recovering => ContinuityState::Recovering,
        CausalContinuity::InvalidUntilSnapshot => ContinuityState::SnapshotRequired,
    }
}

fn hex_sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Debug, thiserror::Error)]
pub enum IngressError {
    #[error("source identity is not bound")]
    IdentityUnbound,
    #[error("source identity binding lock is poisoned")]
    IdentityLock,
    #[error("unsupported strict ingress profile {0}")]
    UnsupportedProfile(String),
    #[error(transparent)]
    Parse(#[from] ParseError),
    #[error("raw frame could not be serialized: {0}")]
    RawSerialization(serde_json::Error),
    #[error("causal envelope is invalid: {0}")]
    InvalidEnvelope(crate::causal_event::CausalEnvelopeError),
}
