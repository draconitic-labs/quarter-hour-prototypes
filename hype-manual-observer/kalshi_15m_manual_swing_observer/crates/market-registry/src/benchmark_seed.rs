use observer_domain::Asset;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct BenchmarkSeed {
    pub asset: Asset,
    pub series_ticker: &'static str,
    pub benchmark_id: &'static str,
    pub methodology_family: &'static str,
    pub constituent_venues: &'static [&'static str],
    pub calculation_cadence_ms: u64,
    pub retrieval_lag_seconds: u64,
    pub evidence_date: &'static str,
}

/// Dated discovery seeds. Live market detail and current methodology records always win.
pub const BENCHMARK_SEEDS: &[BenchmarkSeed] = &[
    BenchmarkSeed {
        asset: Asset::Bitcoin,
        series_ticker: "KXBTC15M",
        benchmark_id: "BRTI",
        methodology_family: "CME CF Real Time Indices",
        constituent_venues: &[
            "Bitstamp",
            "Coinbase",
            "Kraken",
            "Gemini",
            "Bullish",
            "Crypto.com",
            "LMAX Digital",
        ],
        calculation_cadence_ms: 200,
        retrieval_lag_seconds: 10,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Ether,
        series_ticker: "KXETH15M",
        benchmark_id: "ETHUSD_RTI",
        methodology_family: "CME CF Real Time Indices",
        constituent_venues: &[
            "Bitstamp",
            "Kraken",
            "Gemini",
            "Coinbase",
            "LMAX Digital",
            "Crypto.com",
            "Bullish",
        ],
        calculation_cadence_ms: 200,
        retrieval_lag_seconds: 10,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Solana,
        series_ticker: "KXSOL15M",
        benchmark_id: "SOLUSD_RTI",
        methodology_family: "CME CF Real Time Indices",
        constituent_venues: &[
            "Coinbase",
            "Kraken",
            "Gemini",
            "LMAX Digital",
            "Bitstamp",
            "Crypto.com",
        ],
        calculation_cadence_ms: 200,
        retrieval_lag_seconds: 10,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Xrp,
        series_ticker: "KXXRP15M",
        benchmark_id: "XRPUSD_RTI",
        methodology_family: "CME CF Real Time Indices",
        constituent_venues: &[
            "Bitstamp",
            "Kraken",
            "LMAX Digital",
            "Coinbase",
            "Crypto.com",
        ],
        calculation_cadence_ms: 200,
        retrieval_lag_seconds: 10,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Near,
        series_ticker: "KXNEAR15M",
        benchmark_id: "NEARUSD_RTI",
        methodology_family: "CME CF Real Time Indices",
        constituent_venues: &["Coinbase", "Kraken", "Crypto.com"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Dogecoin,
        series_ticker: "KXDOGE15M",
        benchmark_id: "DOGEUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Gemini", "Kraken", "Crypto.com", "Bitstamp"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Bnb,
        series_ticker: "KXBNB15M",
        benchmark_id: "BNBUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Kraken"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Hype,
        series_ticker: "KXHYPE15M",
        benchmark_id: "HYPEUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Bitstamp", "Coinbase", "Kraken"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Zcash,
        series_ticker: "KXZEC15M",
        benchmark_id: "ZECUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Kraken"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-12",
    },
    BenchmarkSeed {
        asset: Asset::Ton,
        series_ticker: "KXTON15M",
        benchmark_id: "TONUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Kraken"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-13",
    },
    BenchmarkSeed {
        asset: Asset::Cardano,
        series_ticker: "KXADA15M",
        benchmark_id: "ADAUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Kraken", "Bitstamp"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-13",
    },
    BenchmarkSeed {
        asset: Asset::BitcoinCash,
        series_ticker: "KXBCH15M",
        benchmark_id: "BCHUSD_RTI",
        methodology_family: "CF Spot Rate",
        constituent_venues: &["Coinbase", "Kraken", "Bitstamp"],
        calculation_cadence_ms: 1000,
        retrieval_lag_seconds: 30,
        evidence_date: "2026-08-13",
    },
];

pub fn seed_for_series(series: &str) -> Option<&'static BenchmarkSeed> {
    BENCHMARK_SEEDS
        .iter()
        .find(|seed| seed.series_ticker == series)
}

pub fn asset_for_series(series: &str) -> Asset {
    if let Some(seed) = seed_for_series(series) {
        return seed.asset;
    }
    match series {
        "KXCRYPTOCOMP15M" | "KXCRYPTOLEAD15M" => Asset::Composite,
        other if other.ends_with("15M") && other.starts_with("KX") => Asset::Unknown,
        _ => Asset::Unknown,
    }
}
