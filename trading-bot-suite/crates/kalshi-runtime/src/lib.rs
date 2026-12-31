//! Kalshi transport, schema, discovery, exact book, fee, and reconciliation code.

pub mod auth;
pub mod book;
pub mod discovery;
pub mod fees;
pub mod reconcile;
pub mod rest;
pub mod ws;

pub use auth::{CredentialConfig, CredentialMaterial, SignedHeaders, signing_message};
pub use book::{
    BookApply, BookReconciler, KalshiBookSnapshot, KalshiDelta, KalshiTradePrint, parse_delta,
    parse_snapshot, parse_snapshot_for_ticker, parse_trade,
};
pub use discovery::{
    FractionalCapability, MarketDefinition, discover_active_market, discover_successor_market,
    install_predecessor_expiration_strike, parse_market_definition,
};
pub use fees::{
    FeeSchedule, FeeScheduleError, LiquidityFeeSchedule, estimate_taker_fee,
    fee_schedule_from_metadata, liquidity_fee_schedule_from_metadata,
};
pub use reconcile::{
    ExchangeFill, ExchangeOrder, ExchangePosition, Reconciliation, ReconciliationDecodeError,
    parse_balance, parse_fills, parse_orders, parse_position, reconcile_account,
};
pub use rest::{
    EnvironmentEndpoints, HttpClass, KalshiRestClient, OrderTimeInForce, RestError, RestRequest,
};
pub use ws::{
    KalshiEvent, KalshiSubscription, WsError, connect_authenticated, decode_event,
    orderbook_snapshot_request, subscription_messages,
};
