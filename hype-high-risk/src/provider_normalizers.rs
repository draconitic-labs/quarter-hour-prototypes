use crate::normalization::NormalizerRegistry;

/// Register provider-specific decoders for HYPE.
///
/// The transport layer deliberately emits raw payloads. Implement one strict
/// normalizer per profile below, bind documented sequence and timestamp fields,
/// and emit typed `NormalizedEventKind` values. Do not let a permissive parser
/// guess whether a field is a source timestamp, exchange timestamp, sequence,
/// quantity, or price.
///
/// Required profiles:
// - bitstamp_depth
// - centralized_derivatives
// - chainlink_price
// - coinbase_depth
// - hype_identifier_integrity
// - hype_staking
// - hypercore_block
// - hyperevm
// - hyperliquid_bridge
// - hyperliquid_info
// - hyperliquid_liquidation
// - hyperliquid_market
// - independent_probability
// - kalshi_book
// - kalshi_cfbenchmarks_value
// - kalshi_fee_grid
// - kalshi_fill
// - kalshi_market
// - kalshi_own_order
// - kalshi_position
// - kalshi_trade
// - kraken_depth
// - pyth_price
pub fn register(_registry: &mut NormalizerRegistry) {
    // Starting point:
    // _registry.register("kalshi_book", Box::new(KalshiBookNormalizer::new(...)));
    // Repeat for every profile listed above. Replay can already consume
    // canonical records whose payload contains `__normalized_event_kind`.
}
