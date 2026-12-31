//! Shared latest-state source plumbing. Network adapters publish compact causal snapshots;
//! no adapter waits for strategy, UI, or disk work.

pub mod admission;
pub mod benchmark;
pub mod binance;
pub mod clock;
pub mod coinbase;
pub mod contracts;
pub mod data_plane;
pub mod family;
pub mod kraken;
pub mod manifest;
pub mod official_reference;
pub mod pyth;
pub mod route_quote;
pub mod solana_rpc;
pub mod source_frame;
pub mod supervisor;

pub use admission::{
    AdmissionError, AdmissionOutcome, AdmittedSource, CausalClocks, PayloadDigest,
    SourceAvailability, SourceEnvelope, SourceOwner, payload_digest,
};
pub use benchmark::{
    BasisObservation, BasisRate, BookAdmission, BookEnvelope, BoundedBook, ConsolidatedLevel,
    MethodologyFaithfulPublicReconstruction, MethodologyProfile, ReconstructionError,
    ReconstructionResult, UnderlyingLevel, reconstruct_basis,
};
pub use clock::{SourceClock, TimingStats};
pub use contracts::{
    BenchmarkRole, DeliverySemantics, Engine, QuoteUnit, RecoveryPolicy, SOURCE_CONTRACTS,
    SourceContract, SourceKind, TruthPolicy, contract_by_id, contracts_for_asset, validate_catalog,
};
pub use data_plane::{
    AuthoritativePrivateSnapshot, ConsistentEngineCut, DataPlaneError, MAX_ACCOUNT_BYTES,
    MAX_IDENTITY_BYTES, MAX_OPEN_ORDERS, MAX_ORDERED_EVENTS_PER_PROFILE,
    MAX_ORDERED_EVENTS_PER_SOURCE, MAX_PRIVATE_EVENTS, MAX_PRIVATE_PAYLOAD_BYTES,
    MAX_PUBLIC_PAYLOAD_BYTES, MAX_RETAINED_PUBLIC_PAYLOAD_BYTES, OrderedPublicEvent,
    PrivateAdmission, PrivateClocks, PrivateDirective, PrivateError, PrivateEventEnvelope,
    PrivateFactKind, PrivateMode, PrivateNextAction, PrivatePermission, PrivateReadiness,
    PrivateSnapshotSection, PrivateTruthDisposition, ProfileDataPlane, ProfileIdentity,
    PublicAdmission, PublicParent, SharedPayload, authoritative_private_snapshot_digest,
    private_event_envelope_digest, profile_identity, shared_payload, shared_payload_digest,
};
pub use family::{FamilyAccumulator, FamilyAggregate};
pub use manifest::{
    AssetPin, CatalogLimits, DocumentPin, EnvironmentPin, ManifestError, OwnershipPin,
    SourceCatalogManifest,
};
pub use official_reference::{ReferenceObservation, ReferenceState};
pub use source_frame::{
    AggressorSide, BasisFrame, BookFrame, CanonicalObservation, CanonicalSourceFrame,
    ContractDescriptor, DerivativeFrame, DiscoveryFrame, ExecutionOutcomeFrame, MAX_FRAME_ID_BYTES,
    MAX_FRAME_SYMBOL_BYTES, MAX_ROUTE_ID_BYTES, NativeStateFrame, OracleFrame, PredictionFrame,
    ReferenceFrame, RouteFrame, RpcCommitment, RpcFrame, SOURCE_FRAME_SCHEMA_VERSION,
    SourceFrameError, TradeFrame,
};
pub use supervisor::{
    LatestSlot, OrderedPublicQueueOverflow, PrivateEvent, PrivateEventQueue, QueueOverflow,
    SourceSupervisor,
};
