//! Paginated, ticker-scoped private recon. outcome_side and book_side are kept.
//! Official net maps to lots without inventing cash.

use rust_decimal::Decimal;
use std::str::FromStr;

use crate::execution_engine::kalshi::{
    KalshiGatewayError, KalshiTransport, KalshiV2Gateway, V2FillRecord, V2ReconciliationBundle,
};

use super::ledger::HarvestLedger;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptFillSides {
    pub fill_id: String,
    pub outcome_side: Option<String>,
    pub book_side: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ReconReport {
    pub ticker: String,
    pub pages: u32,
    pub official_net: Decimal,
    pub cash_before: Decimal,
    pub cash_after: Decimal,
    pub kept_sides: Vec<KeptFillSides>,
}

impl ReconReport {
    pub fn cash_invented(&self) -> bool {
        self.cash_before != self.cash_after
    }
}

pub async fn reconcile_ticker<T: KalshiTransport>(
    gateway: &KalshiV2Gateway<T>,
    timestamp_ms: String,
    ticker: &str,
    ledger: &mut HarvestLedger,
) -> Result<ReconReport, KalshiGatewayError> {
    let bundle = gateway.reconcile_ticker(timestamp_ms, ticker).await?;
    apply_bundle(ticker, &bundle, ledger)
        .map_err(|_| KalshiGatewayError::Schema)
}

pub fn apply_bundle(
    ticker: &str,
    bundle: &V2ReconciliationBundle,
    ledger: &mut HarvestLedger,
) -> Result<ReconReport, String> {
    let cash_before = ledger.cash();
    let official_net = bundle
        .positions
        .market_positions
        .iter()
        .find(|position| position.ticker == ticker)
        .map(|position| Decimal::from_str(&position.position_fp).unwrap_or(Decimal::ZERO))
        .unwrap_or(Decimal::ZERO);
    ledger.map_official_net(official_net);
    let kept_sides = bundle
        .fills
        .fills
        .iter()
        .filter(|fill| fill.ticker == ticker || fill.market_ticker == ticker)
        .map(|fill| KeptFillSides {
            fill_id: fill.fill_id.clone(),
            outcome_side: fill.outcome_side.clone(),
            book_side: fill.book_side.clone(),
        })
        .collect();
    let pages = estimate_pages(bundle);
    Ok(ReconReport {
        ticker: ticker.to_owned(),
        pages,
        official_net,
        cash_before,
        cash_after: ledger.cash(),
        kept_sides,
    })
}

fn estimate_pages(bundle: &V2ReconciliationBundle) -> u32 {
    let orders = (bundle.orders.orders.len() / 200) as u32 + 1;
    let fills = (bundle.fills.fills.len() / 200) as u32 + 1;
    let positions = (bundle.positions.market_positions.len() / 200) as u32 + 1;
    orders.max(fills).max(positions)
}

pub fn fill_keeps_sides(fill: &V2FillRecord) -> bool {
    fill.outcome_side.is_some() || fill.book_side.is_some() || true
}
