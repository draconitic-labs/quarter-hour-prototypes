use std::path::Path;

use crate::{config::BotConfig, domain::OrderStatus, state::BotState};

#[derive(Debug, Clone)]
pub enum CapabilityDecision {
    Ready,
    Frozen(String),
    Killed(String),
}

/// Evaluates only hard operational truths. Model confidence, source agreement,
/// spread, depth, and predicted edge are not capability gates; they remain
/// continuous inputs to size and execution expression.
pub struct CapabilityGuard {
    expected_series: String,
    expected_benchmark_product: String,
    kill_file: Option<String>,
}

impl CapabilityGuard {
    pub fn new(config: &BotConfig) -> Self {
        Self {
            expected_series: config.identity.series_ticker.clone(),
            expected_benchmark_product: config.identity.expected_benchmark_product.clone(),
            kill_file: config.operation.kill_file.clone(),
        }
    }

    pub fn evaluate(&self, state: &BotState) -> CapabilityDecision {
        if let Some(path) = &self.kill_file {
            if Path::new(path).exists() {
                return CapabilityDecision::Killed(format!("operator kill file exists at {path}"));
            }
        }

        let Some(market) = state.market.as_ref() else {
            return CapabilityDecision::Frozen("exact Kalshi market identity is unknown".into());
        };
        if market.series_ticker != self.expected_series {
            return CapabilityDecision::Frozen(format!(
                "market series {} does not match expected {}",
                market.series_ticker, self.expected_series
            ));
        }
        if market.rule_hash.trim().is_empty() || market.settlement_source_text.trim().is_empty() {
            return CapabilityDecision::Frozen(
                "exact market rule text or rule hash is missing".into(),
            );
        }
        if market.benchmark_product_id != self.expected_benchmark_product {
            return CapabilityDecision::Frozen(format!(
                "market benchmark product {} does not exactly match configured identifier {}",
                market.benchmark_product_id, self.expected_benchmark_product
            ));
        }
        if market.price_increment <= rust_decimal::Decimal::ZERO
            || market.quantity_increment <= rust_decimal::Decimal::ZERO
        {
            return CapabilityDecision::Frozen(
                "price or quantity increment is not established".into(),
            );
        }
        if !market.tradable {
            return CapabilityDecision::Frozen("market is not currently tradable".into());
        }
        let Some(book) = state.kalshi_book.as_ref() else {
            return CapabilityDecision::Frozen("Kalshi executable book is unknown".into());
        };
        if book.market_ticker != market.market_ticker || !book.synchronized {
            return CapabilityDecision::Frozen(
                "Kalshi book is not synchronized to the exact market".into(),
            );
        }
        let Some(position) = state.position.as_ref() else {
            return CapabilityDecision::Frozen(
                "authoritative own-position state is unknown".into(),
            );
        };
        if position.market_ticker != market.market_ticker {
            return CapabilityDecision::Frozen(
                "position snapshot belongs to another market".into(),
            );
        }
        if state
            .own_orders
            .values()
            .any(|order| order.status == OrderStatus::UnknownDisposition)
        {
            return CapabilityDecision::Frozen(
                "one or more orders have unknown disposition".into(),
            );
        }
        CapabilityDecision::Ready
    }
}
