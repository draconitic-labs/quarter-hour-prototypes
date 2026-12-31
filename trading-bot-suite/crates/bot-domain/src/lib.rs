//! Shared exact types and contracts for the runtime.

pub mod allocation;
pub mod fixed;
pub mod market;
pub mod order;
pub mod profile;
pub mod snapshot;

pub use allocation::{AllocationMode, AllocationSettings, QuantityRounding};
pub use fixed::{MoneyMicros, PercentMicros, PriceMicros, QuantityCenticontracts};
pub use market::{
    Asset, ExecutableBook, Outcome, PriceDirection, PriceRange, PriceRangeSet, RuntimeState,
};
pub use order::{
    Ambiguity, ClientOrderId, EntryTimeInForce, ExitTimeInForce, LifecycleCandidate,
    LifecycleExitBasis, LifecycleKind, OrderAction, OrderStatus, OwnedLifecycle, OwnedOrder,
    OwnedPositionBasis, StructuralEntryBasis, StructuralLifecycleIdentity, TargetDecision,
    TargetSide,
};
pub use profile::{
    BotProfile, Environment, FreshnessConfig, HorizonConfig, LogConfig, is_selected_leg_id,
    is_selected_leg_profile,
};
pub use snapshot::{
    AccountSnapshot, CausalMarketState, SourceFamily, SourceSnapshot, SourceStatus, SourceValue,
    TradeAggressor, UiSnapshot,
};
