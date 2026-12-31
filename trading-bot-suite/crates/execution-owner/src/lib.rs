//! Single-writer lifecycle and exact sizing. Strategies never call a gateway.

pub mod lease;
pub mod owner;
pub mod shutdown;
pub mod sizing;
pub mod state;

pub use lease::{LeaseError, WriterLease};
pub use owner::{CreateRequest, ExchangeView, ExecutionOwner, Gateway, MutationResult, OwnerEvent};
pub use sizing::{
    SizingResult, entry_debit, exit_balance_rounding_cost, notional, size_for_calibration,
    size_for_spend,
};
pub use state::{OwnerState, PositionState};
