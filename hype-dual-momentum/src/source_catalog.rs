use crate::domain::{Asset, EventPriority, SourceRole};

#[derive(Debug, Clone)]
pub struct SourceDefinition {
    pub id: &'static str,
    pub purpose: &'static str,
    pub roles: Vec<SourceRole>,
    pub priority: EventPriority,
    pub normalization_profile: &'static str,
}

pub fn expected_asset() -> Asset {
    Asset::Hype
}

pub fn expected_series_ticker() -> &'static str {
    "KXHYPE15M"
}

pub fn expected_benchmark_product() -> &'static str {
    "HYPEUSD_RTI"
}

/// Diagnostic discovery evidence only. These observed/documented variants are
/// not an accepted bind rule and must not be silently normalized as equivalent.
/// The current skeleton's `risk.rs` still accepts this list; that unsafe behavior
/// remains visible for replacement by the fail-closed identity guard in build
/// Phase 1. Cleanup does not choose or invent the live product identifier.
pub fn benchmark_product_aliases() -> Vec<&'static str> {
    vec!["HYPEUSD_RTI", "HYPEUSDRTI", "UHYPEUSDRTI"]
}

pub fn benchmark_name() -> &'static str {
    "CF Hyperliquid-Dollar Spot Rate"
}

pub fn blueprint_thesis() -> &'static str {
    "Four separable paths: Hyperliquid native spot, Hyperliquid perpetual futures, the external benchmark constituents Bitstamp, Coinbase Exchange, and Kraken, and the Kalshi probability book."
}

pub fn source_definitions() -> Vec<SourceDefinition> {
    vec![
        SourceDefinition {
            id: "kalshi_market_discovery",
            purpose: "Discover the exact active market ticker, event, open and close times, live rule text, strike, and lifecycle generation.",
            roles: vec![SourceRole::KalshiMarket],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_market",
        },
        SourceDefinition {
            id: "kalshi_orderbook",
            purpose: "Maintain the exact-ticker Kalshi order-book snapshot and sequence-bearing deltas for both contract sides.",
            roles: vec![SourceRole::KalshiMarket],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_book",
        },
        SourceDefinition {
            id: "kalshi_trades",
            purpose: "Preserve every Kalshi trade print and aggressor inference available from the official stream.",
            roles: vec![SourceRole::KalshiMarket],
            priority: EventPriority::Protected,
            normalization_profile: "kalshi_trade",
        },
        SourceDefinition {
            id: "kalshi_private_orders",
            purpose: "Maintain authoritative own-order acknowledgements, amendments, cancels, rejections, and unknown dispositions.",
            roles: vec![SourceRole::KalshiAccount],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_own_order",
        },
        SourceDefinition {
            id: "kalshi_private_fills",
            purpose: "Maintain authoritative private fills with fixed-point price, quantity, and fee fields.",
            roles: vec![SourceRole::KalshiAccount],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_fill",
        },
        SourceDefinition {
            id: "kalshi_positions",
            purpose: "Reconcile authoritative signed YES or NO exposure for the exact market.",
            roles: vec![SourceRole::KalshiAccount],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_position",
        },
        SourceDefinition {
            id: "kalshi_fee_price_grid",
            purpose: "Snapshot the current fee metadata, price increment, quantity increment, and order constraints.",
            roles: vec![SourceRole::KalshiAccount, SourceRole::KalshiMarket],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_fee_grid",
        },
        SourceDefinition {
            id: "kalshi_cfbenchmarks_value",
            purpose: "Receive the official settlement-aligned benchmark values, sequence, source time, trailing average, and quarter-hour accumulator.",
            roles: vec![SourceRole::OfficialBenchmark],
            priority: EventPriority::Critical,
            normalization_profile: "kalshi_cfbenchmarks_value",
        },
        SourceDefinition {
            id: "independent_probability_market",
            purpose: "Represent a separately formed probability path only after a current documented or positively observed market is bound.",
            roles: vec![SourceRole::IndependentProbability],
            priority: EventPriority::Protected,
            normalization_profile: "independent_probability",
        },
        SourceDefinition {
            id: "cf_bitstamp_hype_usd",
            purpose: "Bitstamp HYPE United States dollar constituent order book.",
            roles: vec![SourceRole::ConstituentBook],
            priority: EventPriority::Critical,
            normalization_profile: "bitstamp_depth",
        },
        SourceDefinition {
            id: "cf_coinbase_hype_usd",
            purpose: "Coinbase Exchange HYPE United States dollar constituent order book.",
            roles: vec![SourceRole::ConstituentBook],
            priority: EventPriority::Critical,
            normalization_profile: "coinbase_depth",
        },
        SourceDefinition {
            id: "cf_kraken_hype_usd",
            purpose: "Kraken HYPE United States dollar constituent order book.",
            roles: vec![SourceRole::ConstituentBook],
            priority: EventPriority::Critical,
            normalization_profile: "kraken_depth",
        },
        SourceDefinition {
            id: "hyperliquid_hype_spot",
            purpose: "Native Hyperliquid HYPE spot book, trades, and active-asset context.",
            roles: vec![SourceRole::NativeProtocol, SourceRole::PriceDiscoveryLeader],
            priority: EventPriority::Critical,
            normalization_profile: "hyperliquid_market",
        },
        SourceDefinition {
            id: "hyperliquid_hype_perpetual",
            purpose: "Native Hyperliquid HYPE perpetual book, trades, funding, open interest, and mark state.",
            roles: vec![SourceRole::Derivatives, SourceRole::PriceDiscoveryLeader],
            priority: EventPriority::Critical,
            normalization_profile: "hyperliquid_market",
        },
        SourceDefinition {
            id: "hyperliquid_liquidations",
            purpose: "Hyperliquid liquidation and backstop-liquidity events.",
            roles: vec![SourceRole::Derivatives, SourceRole::NativeProtocol],
            priority: EventPriority::Protected,
            normalization_profile: "hyperliquid_liquidation",
        },
        SourceDefinition {
            id: "hyperliquid_info",
            purpose: "Hyperliquid information endpoint snapshots for asset, margin, funding, and open-interest context.",
            roles: vec![SourceRole::NativeProtocol],
            priority: EventPriority::Replaceable,
            normalization_profile: "hyperliquid_info",
        },
        SourceDefinition {
            id: "hypercore_blocks",
            purpose: "HyperCore block and matching-layer state.",
            roles: vec![SourceRole::NativeChain, SourceRole::NativeProtocol],
            priority: EventPriority::Protected,
            normalization_profile: "hypercore_block",
        },
        SourceDefinition {
            id: "hyperevm_state",
            purpose: "HyperEVM block, transaction, contract, and gas state relevant to HYPE.",
            roles: vec![SourceRole::NativeChain],
            priority: EventPriority::Protected,
            normalization_profile: "hyperevm",
        },
        SourceDefinition {
            id: "hype_staking_state",
            purpose: "HYPE staking delegation, lock, unlock, and reward state.",
            roles: vec![SourceRole::NativeProtocol],
            priority: EventPriority::Replaceable,
            normalization_profile: "hype_staking",
        },
        SourceDefinition {
            id: "hyperliquid_bridge_state",
            purpose: "Bridge deposits, withdrawals, pending state, and inventory movement.",
            roles: vec![SourceRole::NativeProtocol],
            priority: EventPriority::Protected,
            normalization_profile: "hyperliquid_bridge",
        },
        SourceDefinition {
            id: "centralized_hype_derivatives",
            purpose: "Additional centralized-exchange HYPE derivatives discovery after exact market support is confirmed.",
            roles: vec![SourceRole::Derivatives, SourceRole::PriceDiscoveryLeader],
            priority: EventPriority::Protected,
            normalization_profile: "centralized_derivatives",
        },
        SourceDefinition {
            id: "pyth_hype_oracle",
            purpose: "Pyth HYPE price, confidence, publisher, and publication state.",
            roles: vec![SourceRole::Oracle],
            priority: EventPriority::Replaceable,
            normalization_profile: "pyth_price",
        },
        SourceDefinition {
            id: "chainlink_hype_oracle",
            purpose: "Chainlink HYPE feed state when a current supported feed is positively established.",
            roles: vec![SourceRole::Oracle],
            priority: EventPriority::Replaceable,
            normalization_profile: "chainlink_price",
        },
        SourceDefinition {
            id: "hype_identifier_integrity",
            purpose: "Exact Kalshi rule text, benchmark discovery response, and HYPEUSD_RTI versus UHYPEUSDRTI identifier evidence.",
            roles: vec![SourceRole::OfficialBenchmark, SourceRole::Context],
            priority: EventPriority::Critical,
            normalization_profile: "hype_identifier_integrity",
        },
    ]
}
