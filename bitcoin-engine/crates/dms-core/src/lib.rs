//! Single-owner coordinator, lifecycle, execution, adapters, and recorder.

pub mod adapters;
pub mod config;
pub mod coordinator;
pub mod execution;
pub mod flagship_strategy;
pub mod kalshi;
pub mod kalshi_stream;
pub mod leader_stream;
pub mod lifecycle;
pub mod prediction_stream;
pub mod recorder;
pub mod replay;
pub mod state_assembler;
pub mod trade_stream;
pub mod transport;
