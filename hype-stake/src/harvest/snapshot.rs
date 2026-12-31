//! UI projection. Presentation-only; does not trade.

use chrono::Utc;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::order_book::{ExecutablePath, ExecutableMarketState};

use super::{detector::ExcursionPhase, runtime::HarvestRuntime};

#[derive(Debug, Clone, Serialize)]
pub struct UiOrder {
    pub id: String,
    pub side: String,
    pub action: String,
    pub quantity: String,
    pub limit: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct UiSnapshot {
    pub bot_name: String,
    pub profile_line: String,
    pub asset: String,
    pub environment: String,
    pub window_close: String,
    pub ticker: String,
    pub on: bool,
    pub mode: String,
    pub engine: String,
    pub live_write: String,
    pub live_write_permitted: bool,
    pub readiness: String,
    pub generation: String,
    pub side: String,
    pub desired_side: String,
    pub quantity: String,
    pub fee_inclusive_debit: String,
    pub cash: String,
    pub residuals: String,
    pub source_age_ms: u64,
    pub last_decision: String,
    pub allocation: String,
    pub paper: bool,
    pub live: bool,
    pub yes_mid: Option<String>,
    pub yes_mid_pct: Option<String>,
    pub yes_bid: Option<String>,
    pub yes_ask: Option<String>,
    pub yes_bid_qty: Option<String>,
    pub yes_ask_qty: Option<String>,
    pub yes_mid_f: Option<f64>,
    pub book_state: String,
    pub close_label: String,
    pub strike: String,
    pub book_seq: String,
    pub market_clock: String,
    pub causal_cut: String,
    pub detector_phase: String,
    pub parent_sign: String,
    pub child_sign: String,
    pub owner_phase: String,
    pub gross_yes: String,
    pub gross_no: String,
    pub fees: String,
    pub cycles: usize,
    pub orders: Vec<UiOrder>,
    pub events: Vec<String>,
    pub v2_ready: bool,
    pub public_ready: bool,
    pub structure_before_start: bool,
    pub venue_submit: String,
    pub venue_last_error: String,
    pub venue_balance: Option<String>,
    pub book_source: String,
}

impl HarvestRuntime {
    pub fn ui_snapshot(&self) -> UiSnapshot {
        let snap = self.snapshot();
        let owner = self.owner_view();
        let discovery = self.discovery();
        let books = self.books();
        let (yes_bid, yes_bid_qty, yes_ask, yes_ask_qty, yes_mid) = book_quotes(books);
        let ticker = if snap.generation == "unbound" {
            "DISCOVERING".into()
        } else {
            snap.generation.clone()
        };
        let close_label = discovery
            .map(|d| remaining_label(d.close_time))
            .unwrap_or_else(|| "—".into());
        let public_ready = books.is_some();
        let v2_ready = self.gateway_kind() == super::gateway::GatewayKind::KalshiV2;
        let detector = self.detector_view();
        UiSnapshot {
            bot_name: "HYPE Harvest".into(),
            profile_line: format!(
                "HYPE · production · {}",
                discovery
                    .map(|d| d.market_ticker.as_str())
                    .unwrap_or("KXHYPE15M")
            ),
            asset: "HYPE".into(),
            environment: "PRODUCTION".into(),
            window_close: close_label.clone(),
            ticker,
            on: snap.on,
            mode: snap.mode,
            engine: if snap.on {
                "LIVEON".into()
            } else if public_ready {
                "READYOFF".into()
            } else {
                "CONNECTING".into()
            },
            live_write: if snap.on && v2_ready {
                "PERMITTED".into()
            } else {
                "DENIED".into()
            },
            live_write_permitted: snap.on && v2_ready,
            readiness: if self.venue_submits_blocked() {
                format!(
                    "On, but venue submit is blocked: HTTP {} ({}). Off/On after the path or credentials are fixed. PERMITTED is local, not a venue ack.",
                    self.last_venue_status(),
                    self.last_venue_reason()
                )
            } else if snap.on && v2_ready {
                format!(
                    "On. Local write bit is PERMITTED. Venue submit is {}.",
                    self.venue_submit_label()
                )
            } else if snap.on {
                "On. Live trading uses Kalshi V2 at the current allocation.".into()
            } else if public_ready {
                "Ready for On. Trading remains Off until you choose On.".into()
            } else {
                "Waiting for active KXHYPE15M discovery.".into()
            },
            generation: snap.generation,
            side: snap.side.clone(),
            desired_side: owner
                .desired_side
                .map(|side| format!("{side:?}").to_uppercase())
                .or_else(|| detector.as_ref().and_then(|d| d.0.clone()))
                .unwrap_or_else(|| snap.side.clone()),
            quantity: snap.quantity.to_string(),
            fee_inclusive_debit: snap.fee_inclusive_debit.to_string(),
            cash: snap.cash.to_string(),
            residuals: snap.residuals,
            source_age_ms: snap.source_age_ns / 1_000_000,
            last_decision: snap.last_decision,
            allocation: snap.allocation.to_string(),
            paper: snap.paper,
            live: snap.live,
            yes_mid: yes_mid.map(|v| format!("{v:.4}")),
            yes_mid_pct: yes_mid.map(|v| format!("{:.1}%", v * 100.0)),
            yes_bid: yes_bid.map(|v| format!("${v:.4}")),
            yes_ask: yes_ask.map(|v| format!("${v:.4}")),
            yes_bid_qty: yes_bid_qty.map(|v| format!("{v:.2}")),
            yes_ask_qty: yes_ask_qty.map(|v| format!("{v:.2}")),
            yes_mid_f: yes_mid,
            book_state: if books.is_some() {
                "SYNCHRONIZED".into()
            } else {
                "NO BOOK".into()
            },
            close_label,
            strike: discovery
                .map(|_| "rule-bound".to_string())
                .unwrap_or_else(|| "—".into()),
            book_seq: books
                .map(|m| m.microstructure.observed_monotonic_ns.to_string())
                .unwrap_or_else(|| "—".into()),
            market_clock: Utc::now().format("%Y-%m-%d %H:%M:%S").to_string(),
            causal_cut: format!("{}ms", snap.source_age_ns / 1_000_000),
            detector_phase: detector
                .as_ref()
                .map(|d| d.1.clone())
                .unwrap_or_else(|| "UNINITIALIZED".into()),
            parent_sign: detector
                .as_ref()
                .and_then(|d| d.2.clone())
                .unwrap_or_else(|| "—".into()),
            child_sign: detector
                .as_ref()
                .and_then(|d| d.3.clone())
                .unwrap_or_else(|| "—".into()),
            owner_phase: format!("{:?}", owner.phase).to_uppercase(),
            gross_yes: self.account_view().gross_yes.to_string(),
            gross_no: self.account_view().gross_no.to_string(),
            fees: self.account_view().fees.to_string(),
            cycles: self.account_view().cycles,
            orders: self.ui_orders(),
            events: self.ui_events(),
            v2_ready,
            public_ready,
            structure_before_start: self.generation_bound() && !snap.on && !snap.paper,
            venue_submit: self.venue_submit_label(),
            venue_last_error: self.last_venue_reason().to_owned(),
            venue_balance: self.venue_balance().map(|balance| balance.to_string()),
            book_source: self.book_source().to_owned(),
        }
    }

    fn owner_view(&self) -> super::owner::OwnerSnapshot {
        // Owner snapshot is private to runtime; expose via a thin helper.
        self.owner_snapshot()
    }

    fn detector_view(&self) -> Option<(Option<String>, String, Option<String>, Option<String>)> {
        let state = self.detector_state()?;
        let wanted = state.parent.sign.map(|sign| match sign {
            super::detector::LegSign::YesUp => "YES".into(),
            super::detector::LegSign::YesDown => "NO".into(),
        });
        let phase = match state.phase {
            ExcursionPhase::Uninitialized => "UNINITIALIZED",
            ExcursionPhase::Continuation => "CONTINUATION",
            ExcursionPhase::Pause => "PAUSE",
            ExcursionPhase::ReversalAttempt => "REVERSAL ATTEMPT",
            ExcursionPhase::ConfirmedTurn => "CONFIRMED TURN",
            ExcursionPhase::ResumedContinuation => "RESUMED",
        };
        let parent = state.parent.sign.map(|s| format!("{s:?}"));
        let child = state.child.sign.map(|s| format!("{s:?}"));
        Some((wanted, phase.into(), parent, child))
    }
}

fn book_quotes(
    market: Option<&ExecutableMarketState>,
) -> (
    Option<Decimal>,
    Option<Decimal>,
    Option<Decimal>,
    Option<Decimal>,
    Option<f64>,
) {
    let Some(market) = market else {
        return (None, None, None, None, None);
    };
    let bid = market.curve(ExecutablePath::YesSell).levels.first();
    let ask = market.curve(ExecutablePath::YesBuy).levels.first();
    let yes_bid = bid.map(|level| level.price);
    let yes_ask = ask.map(|level| level.price);
    let mid = match (yes_bid, yes_ask) {
        (Some(bid), Some(ask)) => ((bid + ask) / Decimal::from(2u32))
            .to_string()
            .parse::<f64>()
            .ok(),
        _ => None,
    };
    (
        yes_bid,
        bid.map(|level| level.available_quantity),
        yes_ask,
        ask.map(|level| level.available_quantity),
        mid,
    )
}

fn remaining_label(close: chrono::DateTime<Utc>) -> String {
    let delta = close.signed_duration_since(Utc::now());
    if delta.num_seconds() <= 0 {
        return "CLOSED".into();
    }
    let secs = delta.num_seconds();
    format!("{}m {}s", secs / 60, secs % 60)
}
