use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausalEnvelope<T> {
    pub event_id: String,
    pub source_id: String,
    pub instrument: String,
    pub connection_generation: u64,
    pub provider_time: Option<DateTime<Utc>>,
    pub exchange_time: Option<DateTime<Utc>>,
    pub local_receive_wall: DateTime<Utc>,
    pub local_receive_monotonic_ns: u64,
    pub sequence: Option<u64>,
    pub update_id: Option<String>,
    pub parser_version: String,
    pub schema_version: u16,
    pub event_type: CausalEventType,
    pub continuity: Continuity,
    pub provenance: Provenance,
    pub payload: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CausalEventType {
    Discovery,
    Lifecycle,
    BookSnapshot,
    BookDelta,
    Ticker,
    Trade,
    Benchmark,
    OwnOrder,
    Fill,
    Position,
    Reconciliation,
    AssetContext,
    Recovery,
    Heartbeat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Continuity {
    pub state: ContinuityState,
    pub expected_next_sequence: Option<u64>,
    pub observed_sequence: Option<u64>,
    pub skipped_versions: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuityState {
    Continuous,
    Gap,
    Duplicate,
    Recovering,
    InvalidUntilSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Provenance {
    pub raw_frame_sha256: String,
    pub parent_event_ids: Vec<String>,
    pub parent_available_monotonic_ns: Vec<u64>,
    pub derived_compute_ns: u64,
}

impl<T> CausalEnvelope<T> {
    pub fn validate_causal_availability(&self) -> Result<(), CausalEnvelopeError> {
        if self.source_id.trim().is_empty() || self.instrument.trim().is_empty() {
            return Err(CausalEnvelopeError::IdentityMissing);
        }
        if self.parser_version.trim().is_empty() || self.schema_version == 0 {
            return Err(CausalEnvelopeError::VersionMissing);
        }
        if self.provenance.parent_event_ids.len()
            != self.provenance.parent_available_monotonic_ns.len()
        {
            return Err(CausalEnvelopeError::ParentCardinalityMismatch);
        }
        let earliest = self
            .provenance
            .parent_available_monotonic_ns
            .iter()
            .copied()
            .max()
            .unwrap_or(0)
            .saturating_add(self.provenance.derived_compute_ns);
        if self.local_receive_monotonic_ns < earliest {
            return Err(CausalEnvelopeError::BeforeParentsAvailable);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CausalEnvelopeError {
    #[error("source or instrument identity is missing")]
    IdentityMissing,
    #[error("parser or schema version is missing")]
    VersionMissing,
    #[error("parent IDs and parent availability timestamps differ in cardinality")]
    ParentCardinalityMismatch,
    #[error("derived event is timestamped before its parents plus compute time")]
    BeforeParentsAvailable,
}

#[derive(Debug, Clone, Default)]
pub struct SequenceTracker {
    last: Option<u64>,
    valid: bool,
}

impl SequenceTracker {
    pub fn last_sequence(&self) -> Option<u64> {
        self.last
    }

    pub fn snapshot(&mut self, sequence: u64) -> Continuity {
        self.last = Some(sequence);
        self.valid = true;
        self.result(ContinuityState::Continuous, sequence, 0)
    }

    pub fn update(&mut self, sequence: u64) -> Continuity {
        let Some(last) = self.last else {
            self.valid = false;
            return self.result(ContinuityState::InvalidUntilSnapshot, sequence, 0);
        };
        if sequence == last {
            return self.result(ContinuityState::Duplicate, sequence, 0);
        }
        let expected = last.saturating_add(1);
        if !self.valid || sequence != expected {
            self.valid = false;
            return self.result(
                ContinuityState::Gap,
                sequence,
                sequence.saturating_sub(expected),
            );
        }
        self.last = Some(sequence);
        self.result(ContinuityState::Continuous, sequence, 0)
    }

    pub fn recovering(&mut self) -> Continuity {
        self.valid = false;
        Continuity {
            state: ContinuityState::Recovering,
            expected_next_sequence: self.last.map(|value| value.saturating_add(1)),
            observed_sequence: None,
            skipped_versions: 0,
        }
    }

    fn result(&self, state: ContinuityState, observed: u64, skipped: u64) -> Continuity {
        Continuity {
            state,
            expected_next_sequence: self.last.map(|value| value.saturating_add(1)),
            observed_sequence: Some(observed),
            skipped_versions: skipped,
        }
    }
}
