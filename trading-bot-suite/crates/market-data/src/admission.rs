use std::collections::{BTreeMap, VecDeque};

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::contracts::{SourceContract, TruthPolicy, contract_by_id};

pub type PayloadDigest = [u8; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CausalClocks {
    pub source_event_ms: Option<i64>,
    pub source_publication_ms: Option<i64>,
    pub local_receive_ns: u64,
    pub local_retrieval_ns: u64,
    pub local_admission_ns: u64,
}

impl CausalClocks {
    pub fn validate(self) -> Result<(), AdmissionError> {
        if self.local_receive_ns > self.local_retrieval_ns
            || self.local_retrieval_ns > self.local_admission_ns
        {
            return Err(AdmissionError::ClockOrder);
        }
        if matches!(
            (self.source_event_ms, self.source_publication_ms),
            (Some(event), Some(publication)) if publication < event
        ) {
            return Err(AdmissionError::PublisherPrecedesEvent);
        }
        Ok(())
    }
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq)]
pub struct SourceEnvelope<T> {
    pub contract_id: &'static str,
    pub instrument_id: String,
    pub schema_version: u32,
    pub connection_generation: u64,
    pub sequence: u64,
    pub clocks: CausalClocks,
    pub payload_digest: PayloadDigest,
    pub payload: T,
    pub snapshot: bool,
    pub gap: bool,
    pub parse_valid: bool,
    pub checksum_valid: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AdmittedSource<T> {
    pub contract_id: &'static str,
    pub instrument_id: String,
    pub schema_version: u32,
    pub connection_generation: u64,
    pub sequence: u64,
    pub first_clocks: CausalClocks,
    pub payload_digest: PayloadDigest,
    pub payload: T,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AdmissionOutcome<T> {
    Accepted(AdmittedSource<T>),
    Duplicate(AdmittedSource<T>),
    IgnoredStale,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SourceAvailability {
    pub eligible: bool,
    pub reliability: f64,
    pub age_ms: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AdmissionError {
    #[error("unknown source contract: {0}")]
    UnknownContract(&'static str),
    #[error("envelope contract does not match its owner")]
    ContractMismatch,
    #[error("instrument identity is empty or schema version is zero")]
    InvalidIdentity,
    #[error("local receive/retrieval/admission clocks are out of order")]
    ClockOrder,
    #[error("publisher clock precedes the source event clock")]
    PublisherPrecedesEvent,
    #[error("payload is malformed or failed its checksum")]
    InvalidPayload,
    #[error("initial or reconnect generation requires a valid snapshot")]
    SnapshotRequired,
    #[error("connection generation is zero, skipped, or invalidated")]
    InvalidGeneration,
    #[error("a sequence gap invalidated the active generation")]
    SequenceGap,
    #[error("one logical version has contradictory payload bytes")]
    ConflictingVersion,
}

#[derive(Debug)]
pub struct SourceOwner<T> {
    contract: &'static SourceContract,
    replay_capacity: usize,
    active_generation: Option<u64>,
    last_sequence: Option<u64>,
    generation_valid: bool,
    latest: Option<AdmittedSource<T>>,
    replay: BTreeMap<(u64, u64), AdmittedSource<T>>,
    replay_order: VecDeque<(u64, u64)>,
}

impl<T> SourceOwner<T>
where
    T: Clone + PartialEq,
{
    pub fn new(contract_id: &'static str) -> Result<Self, AdmissionError> {
        Self::with_replay_capacity(contract_id, 1_024)
    }

    pub fn with_replay_capacity(
        contract_id: &'static str,
        replay_capacity: usize,
    ) -> Result<Self, AdmissionError> {
        let contract =
            contract_by_id(contract_id).ok_or(AdmissionError::UnknownContract(contract_id))?;
        Ok(Self {
            contract,
            replay_capacity: replay_capacity.max(1),
            active_generation: None,
            last_sequence: None,
            generation_valid: false,
            latest: None,
            replay: BTreeMap::new(),
            replay_order: VecDeque::new(),
        })
    }

    #[must_use]
    pub const fn contract(&self) -> &'static SourceContract {
        self.contract
    }

    #[must_use]
    pub const fn active_generation(&self) -> Option<u64> {
        self.active_generation
    }

    #[must_use]
    pub const fn generation_valid(&self) -> bool {
        self.generation_valid
    }

    #[must_use]
    pub fn latest(&self) -> Option<&AdmittedSource<T>> {
        self.generation_valid
            .then_some(self.latest.as_ref())
            .flatten()
    }

    pub fn admit(
        &mut self,
        envelope: SourceEnvelope<T>,
    ) -> Result<AdmissionOutcome<T>, AdmissionError> {
        if envelope.contract_id != self.contract.id {
            return Err(AdmissionError::ContractMismatch);
        }
        if envelope.instrument_id.is_empty()
            || envelope.schema_version == 0
            || envelope.connection_generation == 0
            || envelope.sequence == 0
        {
            return Err(AdmissionError::InvalidIdentity);
        }
        envelope.clocks.validate()?;
        if !envelope.parse_valid || !envelope.checksum_valid {
            return Err(AdmissionError::InvalidPayload);
        }
        if envelope.gap {
            if self.active_generation == Some(envelope.connection_generation) {
                self.invalidate_generation();
            }
            return Err(AdmissionError::SequenceGap);
        }

        let generation = envelope.connection_generation;
        match self.active_generation {
            None => {
                if !envelope.snapshot {
                    return Err(AdmissionError::SnapshotRequired);
                }
                self.start_generation(generation);
            }
            Some(active) if generation < active => return Ok(AdmissionOutcome::IgnoredStale),
            Some(active) if generation > active => {
                if generation != active.saturating_add(1) {
                    return Err(AdmissionError::InvalidGeneration);
                }
                if !envelope.snapshot {
                    return Err(AdmissionError::SnapshotRequired);
                }
                self.start_generation(generation);
            }
            Some(_) if !self.generation_valid => {
                return Err(AdmissionError::InvalidGeneration);
            }
            Some(_) => {}
        }

        let replay_key = (generation, envelope.sequence);
        if let Some(existing) = self.replay.get(&replay_key) {
            if existing.payload_digest == envelope.payload_digest
                && existing.payload == envelope.payload
            {
                return Ok(AdmissionOutcome::Duplicate(existing.clone()));
            }
            self.invalidate_generation();
            return Err(AdmissionError::ConflictingVersion);
        }

        if let Some(last) = self.last_sequence {
            if envelope.sequence < last {
                return Ok(AdmissionOutcome::IgnoredStale);
            }
            if envelope.sequence != last.saturating_add(1) {
                self.invalidate_generation();
                return Err(AdmissionError::SequenceGap);
            }
        }

        let admitted = AdmittedSource {
            contract_id: envelope.contract_id,
            instrument_id: envelope.instrument_id,
            schema_version: envelope.schema_version,
            connection_generation: generation,
            sequence: envelope.sequence,
            first_clocks: envelope.clocks,
            payload_digest: envelope.payload_digest,
            payload: envelope.payload,
        };
        self.last_sequence = Some(admitted.sequence);
        self.latest = Some(admitted.clone());
        self.insert_replay(replay_key, admitted.clone());
        Ok(AdmissionOutcome::Accepted(admitted))
    }

    #[must_use]
    pub fn availability(&self, now_ns: u64) -> SourceAvailability {
        let Some(latest) = self.latest() else {
            return SourceAvailability {
                eligible: false,
                reliability: 0.0,
                age_ms: u64::MAX,
            };
        };
        if now_ns < latest.first_clocks.local_admission_ns {
            return SourceAvailability {
                eligible: false,
                reliability: 0.0,
                age_ms: u64::MAX,
            };
        }
        let elapsed_nanoseconds = now_ns.saturating_sub(latest.first_clocks.local_retrieval_ns);
        let age_in_milliseconds = elapsed_nanoseconds / 1_000_000;
        let within_hard_age = self
            .contract
            .hard_age_ms
            .is_none_or(|hard_age_ms| elapsed_nanoseconds <= hard_age_ms.saturating_mul(1_000_000));
        let reliability = match self.contract.truth {
            TruthPolicy::Optional { half_life_ms } => 2.0_f64.powf(
                -(elapsed_nanoseconds as f64)
                    / half_life_ms.max(1).saturating_mul(1_000_000) as f64,
            ),
            TruthPolicy::Mandatory | TruthPolicy::ConditionalMandatory => 1.0,
        };
        SourceAvailability {
            eligible: within_hard_age,
            reliability: if within_hard_age { reliability } else { 0.0 },
            age_ms: age_in_milliseconds,
        }
    }

    fn start_generation(&mut self, generation: u64) {
        self.active_generation = Some(generation);
        self.last_sequence = None;
        self.generation_valid = true;
        self.latest = None;
    }

    fn invalidate_generation(&mut self) {
        self.generation_valid = false;
        self.latest = None;
    }

    fn insert_replay(&mut self, key: (u64, u64), admitted: AdmittedSource<T>) {
        self.replay.insert(key, admitted);
        self.replay_order.push_back(key);
        while self.replay_order.len() > self.replay_capacity {
            if let Some(oldest) = self.replay_order.pop_front() {
                self.replay.remove(&oldest);
            }
        }
    }
}

#[must_use]
pub fn payload_digest(payload: &[u8]) -> PayloadDigest {
    Sha256::digest(payload).into()
}
