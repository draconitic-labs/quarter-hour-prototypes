//! Phase 8 venue-faithful paired-transition execution primitives.
//!
//! This module is deliberately isolated from the legacy instant-fill owner. It
//! consumes Phase 7 targets plus Phase 4 account/book economics, and exposes an
//! event-driven gateway contract in which submission can never imply a fill.

pub mod coordinator;
pub mod kalshi;
pub mod lifecycle;
pub mod paper;
pub mod planner;
pub mod portfolio;
pub mod rate;
pub mod recovery;
pub mod trace;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    account::LiquidityRole,
    domain::{ContractSide, OrderAction},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueTimeInForce {
    GoodTillCanceled,
    ImmediateOrCancel,
    FillOrKill,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfTradePrevention {
    TakerAtCross,
    Maker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueOrderRequest {
    pub market_ticker: String,
    pub market_generation: String,
    pub transition_id: String,
    pub target_version: u64,
    pub client_order_id: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub quantity: Decimal,
    pub limit_price: Decimal,
    pub time_in_force: VenueTimeInForce,
    pub post_only: bool,
    pub self_trade_prevention: SelfTradePrevention,
    pub cancel_order_on_pause: bool,
    pub reduce_only: bool,
    pub order_group_id: Option<String>,
    pub subaccount: Option<u32>,
    pub expiration_unix_seconds: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueAmendRequest {
    pub order_id: String,
    pub market_ticker: String,
    pub original_client_order_id: String,
    pub updated_client_order_id: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub updated_total_quantity: Decimal,
    pub updated_price: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmissionOutcome {
    AcceptedForProcessing {
        order_id: String,
        client_order_id: String,
        accepted_monotonic_ns: u64,
        #[serde(default)]
        filled_quantity: Decimal,
        #[serde(default)]
        remaining_quantity: Decimal,
        #[serde(default)]
        fill_price: Option<Decimal>,
        #[serde(default)]
        fill_fee: Option<Decimal>,
    },
    Rejected {
        client_order_id: String,
        reason_code: String,
        reason: String,
    },
}

impl SubmissionOutcome {
    pub fn accepted(
        order_id: impl Into<String>,
        client_order_id: impl Into<String>,
        accepted_monotonic_ns: u64,
    ) -> Self {
        Self::AcceptedForProcessing {
            order_id: order_id.into(),
            client_order_id: client_order_id.into(),
            accepted_monotonic_ns,
            filled_quantity: Decimal::ZERO,
            remaining_quantity: Decimal::ZERO,
            fill_price: None,
            fill_fee: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum VenueEvent {
    Acknowledged {
        order_id: String,
        observed_monotonic_ns: u64,
    },
    Resting {
        order_id: String,
        observed_monotonic_ns: u64,
    },
    Fill {
        fill_id: String,
        order_id: String,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
        exact_fee: Decimal,
        observed_monotonic_ns: u64,
    },
    NonFill {
        order_id: String,
        reason: String,
        observed_monotonic_ns: u64,
    },
    CancelAcknowledged {
        order_id: String,
        observed_monotonic_ns: u64,
    },
    Replaced {
        original_order_id: String,
        replacement_order_id: String,
        observed_monotonic_ns: u64,
    },
    Rejected {
        order_id: Option<String>,
        client_order_id: String,
        reason_code: String,
        reason: String,
        observed_monotonic_ns: u64,
    },
    Expired {
        order_id: String,
        observed_monotonic_ns: u64,
    },
    UnknownDisposition {
        order_id: String,
        observed_monotonic_ns: u64,
    },
    MarketClosed {
        order_id: Option<String>,
        observed_monotonic_ns: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationRequest {
    pub market_ticker: String,
    pub market_generation: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayClock {
    pub monotonic_ns: u64,
    pub unix_time_ms: i64,
}

#[async_trait]
pub trait VenueGateway: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    async fn submit(
        &self,
        request: &VenueOrderRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error>;

    async fn cancel(&self, order_id: &str, clock: GatewayClock) -> Result<(), Self::Error>;

    async fn amend(
        &self,
        request: &VenueAmendRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error>;

    async fn request_reconciliation(
        &self,
        request: &ReconciliationRequest,
        clock: GatewayClock,
    ) -> Result<(), Self::Error>;
}
