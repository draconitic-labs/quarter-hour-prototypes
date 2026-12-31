#![allow(dead_code)]

use chrono::{DateTime, Duration, Utc};
use kalshi_hype_dual_momentum_bot::contract_registry::{
    ComparisonSemantics, ContractLifecycle, ContractRecord, EventMetadata, ExchangeMetadata,
    FeeSchedule, MarketMetadata, OpeningReferenceBinding, PriceConvention, PriceGrid, RoundingMode,
    RoundingSpecification, RuleIdentity, ScheduledFeeChange, SeriesMetadata, SettlementSource,
    TieSemantics,
};
use rust_decimal::Decimal;
use std::str::FromStr;

pub fn decimal(value: &str) -> Decimal {
    Decimal::from_str(value).expect("valid fixture decimal")
}

pub fn time(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .expect("valid fixture timestamp")
        .with_timezone(&Utc)
}

pub fn contract(index: u8) -> ContractRecord {
    let open_time = time("2026-08-12T18:00:00Z") + Duration::minutes(15 * i64::from(index));
    let close_time = open_time + Duration::minutes(15);
    let event_ticker = format!("KXHYPE15M-E{index}");
    let market_ticker = format!("KXHYPE15M-M{index}");
    ContractRecord {
        generation_id: format!("generation-{index}"),
        series_ticker: "KXHYPE15M".into(),
        event_ticker: event_ticker.clone(),
        market_ticker,
        lifecycle: ContractLifecycle {
            open_time,
            close_time,
            settlement_time: Some(close_time + Duration::minutes(1)),
            status: if index == 0 { "open" } else { "unopened" }.into(),
        },
        rule: RuleIdentity::from_exact_text(
            "YES if the rounded closing HYPEUSD_RTI average is above the opening reference; otherwise NO.",
            "2026-08-12",
        ),
        settlement_source: SettlementSource {
            identifier: "HYPEUSD_RTI".into(),
            url: "https://example.invalid/official-benchmark".into(),
        },
        opening_reference: OpeningReferenceBinding::MarketTarget {
            value: decimal("42.1250"),
            field_name: "floor_strike".into(),
        },
        comparison: ComparisonSemantics::GreaterThan,
        tie_semantics: TieSemantics::NoWins,
        rounding: RoundingSpecification {
            precision_increment: decimal("0.0001"),
            mode: RoundingMode::HalfUp,
            round_opening: true,
            round_closing: true,
        },
        price_grid: PriceGrid {
            minimum: decimal("0.01"),
            maximum: decimal("0.99"),
            increment: decimal("0.01"),
            levels: (1..100)
                .map(|cents| Decimal::from(cents) / Decimal::from(100u32))
                .collect(),
            convention: PriceConvention::Dollars,
        },
        quantity_increment: Decimal::ONE,
        exchange: ExchangeMetadata {
            venue: "Kalshi".into(),
            api_environment: "fixture".into(),
            market_status: if index == 0 { "active" } else { "initialized" }.into(),
            captured_at: time("2026-08-12T18:07:30Z"),
            raw_metadata_sha256: format!("metadata-{index}"),
        },
        fees: FeeSchedule {
            fee_type: "quadratic_contract_fee".into(),
            multiplier: decimal("0.07"),
            effective_at: time("2026-01-01T00:00:00Z"),
            scheduled_changes: vec![ScheduledFeeChange {
                effective_at: time("2026-09-01T00:00:00Z"),
                fee_type: "quadratic_contract_fee".into(),
                multiplier: decimal("0.06"),
                source_hash: "scheduled-fee-source".into(),
            }],
            source_hash: "current-fee-source".into(),
        },
    }
}

pub fn series() -> SeriesMetadata {
    SeriesMetadata {
        series_ticker: "KXHYPE15M".into(),
        product_code: "HYPE_15_MINUTE".into(),
        title: "HYPE up in fifteen minutes?".into(),
    }
}

pub fn event(contract: &ContractRecord) -> EventMetadata {
    EventMetadata {
        event_ticker: contract.event_ticker.clone(),
        series_ticker: contract.series_ticker.clone(),
        title: contract.event_ticker.clone(),
        open_time: contract.lifecycle.open_time,
        close_time: contract.lifecycle.close_time,
    }
}

pub fn market(contract: ContractRecord) -> MarketMetadata {
    MarketMetadata {
        market_ticker: contract.market_ticker.clone(),
        event_ticker: contract.event_ticker.clone(),
        contract,
    }
}
