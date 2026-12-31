use std::path::Path;

use crate::{config::BotConfig, state::BotState};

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

        let Some(market) = state.market_definition() else {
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
        let book_is_usable = state
            .kalshi_executable
            .four_sided_book
            .as_ref()
            .map(|book| book.market_ticker == market.market_ticker && book.synchronized)
            .unwrap_or_else(|| {
                state.kalshi_executable.market_ticker.as_deref()
                    == Some(market.market_ticker.as_str())
                    && state.kalshi_executable.synchronized
                    && state.kalshi_executable.yes_book.midpoint().is_some()
            });
        if !book_is_usable {
            return CapabilityDecision::Frozen("Kalshi executable book is unknown".into());
        }
        let Some(position_market) = state.account_truth.market_ticker.as_deref() else {
            return CapabilityDecision::Frozen(
                "authoritative own-position state is unknown".into(),
            );
        };
        if position_market != market.market_ticker {
            return CapabilityDecision::Frozen(
                "position snapshot belongs to another market".into(),
            );
        }
        // Unknown disposition is not a strategy-wide capability failure. The
        // account authorizer blocks only unverified risk-increasing orders and
        // continues to permit cancels, reconcile, kill, and proven reduction.
        CapabilityDecision::Ready
    }
}
