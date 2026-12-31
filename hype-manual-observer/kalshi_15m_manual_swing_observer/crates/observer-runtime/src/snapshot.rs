use observer_domain::{
    AdvisoryAction, AdvisorySnapshot, CallMarker, ExactMarketIdentity, MicroThesis,
    ObserverSnapshot, SessionReadiness, WindowInterpretation,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use time::OffsetDateTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiObserverView {
    pub generation: u64,
    pub ticker: String,
    pub title: String,
    pub asset: String,
    pub close_time: String,
    pub time_remaining_ms: u64,
    pub action: String,
    pub action_label: String,
    pub favorable_side: Option<String>,
    pub leg_state: String,
    pub broad_bias: String,
    pub strength: f64,
    pub urgency: f64,
    pub signal_age_ms: u64,
    pub reasons: Vec<String>,
    pub source_quality: f64,
    pub official_benchmark: Option<f64>,
    pub public_replica: Option<f64>,
    pub instantaneous: Option<f64>,
    pub price_source: String,
    pub opening_reference: Option<f64>,
    pub projected_closing: Option<f64>,
    pub required_mean: Option<f64>,
    pub final_count: Option<u32>,
    pub yes_buy: Option<f64>,
    pub yes_sell: Option<f64>,
    pub no_buy: Option<f64>,
    pub no_sell: Option<f64>,
    pub evaluation_quantity: f64,
    pub thesis_state: String,
    pub thesis_id: String,
    pub thesis: MicroThesis,
    pub window: WindowInterpretation,
    pub readiness: SessionReadiness,
    pub completed_theses: Vec<MicroThesis>,
    pub call_markers: Vec<CallMarker>,
    pub rules_primary: Option<String>,
    pub benchmark_id: Option<String>,
    pub scales: Vec<observer_domain::ScaleContribution>,
    pub health: Vec<observer_domain::SourceHealth>,
    pub benchmark_path: Vec<ChartUiPoint>,
    pub replica_path: Vec<ChartUiPoint>,
    pub yes_path: Vec<ChartUiPoint>,
    pub no_path: Vec<ChartUiPoint>,
    pub native_path: Vec<ChartUiPoint>,
    pub yes_cue: String,
    pub no_cue: String,
    pub yes_cue_label: String,
    pub no_cue_label: String,
    pub window_open_unix: i64,
    pub window_close_unix: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChartUiPoint {
    pub time: i64,
    pub value: f64,
}

pub fn action_label(action: AdvisoryAction) -> String {
    match action {
        AdvisoryAction::YesLegForming => "YES LEG FORMING",
        AdvisoryAction::YesEntryFavorable => "YES ENTRY FAVORABLE",
        AdvisoryAction::RideYes => "RIDE YES",
        AdvisoryAction::TakeYesProfit => "TAKE YES PROFIT",
        AdvisoryAction::PrepareFlipToNo => "PREPARE FLIP TO NO",
        AdvisoryAction::NoLegForming => "NO LEG FORMING",
        AdvisoryAction::NoEntryFavorable => "NO ENTRY FAVORABLE",
        AdvisoryAction::RideNo => "RIDE NO",
        AdvisoryAction::TakeNoProfit => "TAKE NO PROFIT",
        AdvisoryAction::PrepareFlipToYes => "PREPARE FLIP TO YES",
        AdvisoryAction::ReversalDeveloping => "REVERSAL DEVELOPING",
        AdvisoryAction::HoldCurrentThesis => "HOLD CURRENT THESIS",
        AdvisoryAction::SourceRecovery => "SOURCE RECOVERY",
        AdvisoryAction::InsufficientEvidence => "INSUFFICIENT EVIDENCE",
    }
    .into()
}

pub fn to_ui(snapshot: &ObserverSnapshot, now: OffsetDateTime) -> UiObserverView {
    let advisory = &snapshot.advisory;
    let cues = side_cues(advisory.action);
    UiObserverView {
        generation: snapshot.generation,
        ticker: snapshot.market.ticker.clone(),
        title: snapshot.market.title.clone(),
        asset: snapshot.market.asset.symbol().into(),
        close_time: snapshot.market.close_time.to_string(),
        time_remaining_ms: advisory.settlement.time_remaining_ms,
        action: serde_plain(&advisory.action),
        action_label: action_label(advisory.action),
        favorable_side: advisory.favorable_side.map(|s| serde_plain(&s)),
        leg_state: serde_plain(&advisory.leg_state),
        broad_bias: serde_plain(&advisory.broad_window_bias),
        strength: advisory.strength,
        urgency: advisory.urgency,
        signal_age_ms: advisory.signal_age_ms,
        reasons: advisory.plain_language_reasons.clone(),
        source_quality: advisory.source_quality,
        official_benchmark: advisory.settlement.official_instantaneous.map(dec_req),
        public_replica: advisory.settlement.public_replica.map(dec_req),
        instantaneous: advisory
            .settlement
            .official_instantaneous
            .or(advisory.settlement.public_replica)
            .map(dec_req),
        price_source: if advisory.settlement.official_instantaneous.is_some() {
            "official benchmark".into()
        } else if advisory.settlement.public_replica.is_some() {
            "public venue median proxy".into()
        } else {
            "unavailable — waiting for selected streams".into()
        },
        opening_reference: advisory.settlement.opening_reference.map(dec_req),
        projected_closing: advisory.settlement.projected_closing_average.map(dec_req),
        required_mean: advisory.settlement.required_remaining_mean.map(dec_req),
        final_count: snapshot.window.final_minute_count,
        yes_buy: advisory
            .executable
            .yes_buy
            .average_price
            .or(advisory.executable.yes_best_ask)
            .filter(|p| *p > Decimal::ZERO)
            .map(dec_req),
        yes_sell: advisory
            .executable
            .yes_sell
            .average_price
            .or(advisory.executable.yes_best_bid)
            .filter(|p| *p > Decimal::ZERO)
            .map(dec_req),
        no_buy: advisory
            .executable
            .no_buy
            .average_price
            .or(advisory.executable.no_best_ask)
            .filter(|p| *p > Decimal::ZERO)
            .map(dec_req),
        no_sell: advisory
            .executable
            .no_sell
            .average_price
            .or(advisory.executable.no_best_bid)
            .filter(|p| *p > Decimal::ZERO)
            .map(dec_req),
        evaluation_quantity: dec_req(advisory.executable.evaluation_quantity),
        thesis_state: advisory.local_micro_thesis.state.clone(),
        thesis_id: advisory.local_micro_thesis.id.to_string(),
        thesis: advisory.local_micro_thesis.clone(),
        window: snapshot.window.clone(),
        readiness: snapshot.readiness.clone(),
        completed_theses: snapshot.completed_theses.clone(),
        call_markers: snapshot.call_markers.clone(),
        rules_primary: snapshot.market.rules_primary.clone(),
        benchmark_id: snapshot.market.benchmark_id.clone(),
        scales: advisory.scale_contributions.clone(),
        health: snapshot.source_health.clone(),
        benchmark_path: path_points(snapshot, "official_benchmark", now),
        replica_path: path_points(snapshot, "public_replica", now),
        yes_path: path_points(snapshot, "kalshi_yes_buy", now),
        no_path: path_points(snapshot, "kalshi_no_buy", now),
        native_path: path_points(snapshot, "native_hyperliquid_spot", now),
        yes_cue: cues.0.to_string(),
        no_cue: cues.1.to_string(),
        yes_cue_label: cues.2,
        no_cue_label: cues.3,
        window_open_unix: snapshot
            .market
            .open_time
            .unwrap_or(snapshot.market.close_time - time::Duration::minutes(15))
            .unix_timestamp(),
        window_close_unix: snapshot.market.close_time.unix_timestamp(),
    }
}

/// The verb-cue mapping lives in signal_engine::cue_for; this adapter only
/// converts the static labels into the owned strings the UI view carries.
fn side_cues(action: AdvisoryAction) -> (&'static str, &'static str, String, String) {
    let (yes_cue, no_cue, yes_label, no_label) = signal_engine::cue_for(action);
    (yes_cue, no_cue, yes_label.into(), no_label.into())
}

fn path_points(snapshot: &ObserverSnapshot, name: &str, now: OffsetDateTime) -> Vec<ChartUiPoint> {
    let mut latest_by_second = BTreeMap::new();
    for point in snapshot.paths.get(name).into_iter().flatten() {
        let time = point.wall_time.unwrap_or(now).unix_timestamp();
        latest_by_second.insert(
            time,
            ChartUiPoint {
                time,
                value: dec_req(point.value),
            },
        );
    }
    latest_by_second.into_values().collect()
}

fn serde_plain<T: Serialize + std::fmt::Debug>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{value:?}").to_ascii_lowercase())
}

fn dec_req(value: Decimal) -> f64 {
    value.to_string().parse().unwrap_or(0.0)
}

pub fn empty_identity(ticker: &str) -> ExactMarketIdentity {
    ExactMarketIdentity {
        ticker: ticker.into(),
        event_ticker: None,
        series_ticker: ticker.split('-').next().unwrap_or(ticker).into(),
        asset: observer_domain::Asset::Hype,
        title: ticker.into(),
        subtitle: None,
        status: observer_domain::MarketStatus::Unknown,
        open_time: None,
        close_time: OffsetDateTime::now_utc() + time::Duration::minutes(15),
        expected_expiration_time: None,
        settlement_source_id: None,
        benchmark_id: Some("HYPEUSD_RTI".into()),
        opening_reference: None,
        yes_predicate: None,
        rules_primary: None,
        rules_secondary: None,
        fee_type: None,
        fee_multiplier: None,
        price_ranges: Vec::new(),
        raw_rule_hash: None,
        category: Some("Crypto".into()),
        frequency: Some("fifteen_min".into()),
        price_level_structure: None,
    }
}

pub fn placeholder_advisory(market: &ExactMarketIdentity) -> AdvisorySnapshot {
    AdvisorySnapshot {
        market_generation: 0,
        market_ticker: market.ticker.clone(),
        issued_at_monotonic_ns: 0,
        action: AdvisoryAction::InsufficientEvidence,
        favorable_side: None,
        leg_state: observer_domain::LegState::InsufficientEvidence,
        broad_window_bias: observer_domain::DirectionalState::Indeterminate,
        local_micro_thesis: observer_domain::MicroThesis::default(),
        strength: 0.0,
        urgency: 0.0,
        signal_age_ms: 0,
        scale_contributions: Vec::new(),
        executable: observer_domain::ExecutableSurface {
            evaluation_quantity: Decimal::TEN,
            yes_buy: empty_quote(),
            yes_sell: empty_quote(),
            no_buy: empty_quote(),
            no_sell: empty_quote(),
            yes_best_bid: None,
            yes_best_ask: None,
            no_best_bid: None,
            no_best_ask: None,
            updated_monotonic_ns: 0,
        },
        settlement: observer_domain::SettlementState {
            opening_reference: market.opening_reference,
            official_instantaneous: None,
            public_replica: None,
            projected_closing_average: None,
            final_minute_sum: Decimal::ZERO,
            final_minute_count: 0,
            required_remaining_mean: None,
            distance_from_reference: None,
            distance_percent: None,
            time_remaining_ms: (market.close_time - OffsetDateTime::now_utc())
                .whole_milliseconds()
                .max(0) as u64,
            exact_window_start_exclusive: None,
            exact_window_end_inclusive: None,
        },
        source_quality: 0.0,
        reason_codes: vec!["WAITING_FOR_SELECTED_MARKET".into()],
        plain_language_reasons: vec!["No selected-market session is ready yet.".into()],
    }
}

fn empty_quote() -> observer_domain::ExecutableQuote {
    observer_domain::ExecutableQuote {
        quantity: Decimal::TEN,
        average_price: None,
        worst_price: None,
        available_quantity: Decimal::ZERO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use observer_domain::ObserverSnapshot;

    #[test]
    fn waiting_now_is_unavailable_not_a_copy_of_target() {
        let market = empty_identity("KXHYPE15M-WAIT");
        let snapshot = ObserverSnapshot {
            generation: 1,
            market: market.clone(),
            advisory: placeholder_advisory(&market),
            source_health: Vec::new(),
            paths: Default::default(),
            window: observer_domain::WindowInterpretation::default(),
            completed_theses: Vec::new(),
            readiness: observer_domain::SessionReadiness {
                ready: false,
                identity_ok: true,
                book_ok: false,
                essential_stream_ok: false,
                between_windows: false,
                label: "waiting for selected book snapshot".into(),
            },
            call_markers: Vec::new(),
        };
        let view = to_ui(&snapshot, OffsetDateTime::now_utc());
        assert!(view.instantaneous.is_none());
        assert_eq!(
            view.price_source,
            "unavailable — waiting for selected streams"
        );
        assert!(view.yes_buy.is_none());
        assert!(view.readiness.label.contains("waiting"));
    }
}
