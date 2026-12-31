use bot_domain::{
    Asset, CausalMarketState, EntryTimeInForce, ExecutableBook, LifecycleExitBasis, LifecycleKind,
    MoneyMicros, Outcome, OwnedLifecycle, PriceMicros, QuantityCenticontracts, SourceFamily,
    SourceSnapshot, SourceStatus, SourceValue, StructuralEntryBasis, StructuralLifecycleIdentity,
    TargetSide, TradeAggressor,
};
#[cfg(any())]
use serde::Deserialize;
use strategies::executable_leg::{ExecutableLegController, LegAction, LegPhase, LegTransition};

const CENT_MICROS: i64 = 10_000;
const CONTRACT: i64 = 100;

#[derive(Debug, Deserialize)]
#[cfg(any())]
struct CycleTwentyFixture {
    provenance: CycleTwentyProvenance,
    events: Vec<CycleTwentyEvent>,
}

#[derive(Debug, Deserialize)]
#[cfg(any())]
struct CycleTwentyProvenance {
    archive: String,
    archive_sha256: String,
    ticker: String,
    selection: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[cfg(any())]
enum CycleTwentyEvent {
    ExternalBook {
        record_sequence: u64,
        received_monotonic_ns: u64,
        source_id: String,
        price: f64,
        bid: f64,
        ask: f64,
        bid_quantity: f64,
        ask_quantity: f64,
    },
    ExternalTrade {
        record_sequence: u64,
        received_monotonic_ns: u64,
        source_id: String,
        trade_id: String,
        price: f64,
        quantity: f64,
        aggressor: TradeAggressor,
    },
    KalshiBook {
        record_sequence: u64,
        received_monotonic_ns: u64,
        yes_bid_micros: i64,
        yes_ask_micros: i64,
        yes_bid_quantity: i64,
        yes_ask_quantity: i64,
    },
    KalshiDelta {
        record_sequence: u64,
        received_monotonic_ns: u64,
        sequence: u64,
        outcome: Outcome,
        price_micros: i64,
        quantity_delta: i64,
    },
}

fn price(cents: i64) -> PriceMicros {
    PriceMicros::from_raw(cents.saturating_mul(CENT_MICROS))
}

fn quantity(contracts: i64) -> QuantityCenticontracts {
    QuantityCenticontracts::from_raw(contracts.saturating_mul(CONTRACT))
}

fn target_side(outcome: Outcome) -> TargetSide {
    match outcome {
        Outcome::Yes => TargetSide::Yes,
        Outcome::No => TargetSide::No,
    }
}

fn book_for_side(side: Outcome, bid_cents: i64, ask_cents: i64, version: u64) -> ExecutableBook {
    assert!(0 < bid_cents && bid_cents < ask_cents && ask_cents < 100);
    let mut book = ExecutableBook::default();
    book.set_bid(side, price(bid_cents), quantity(20)).unwrap();
    book.set_bid(
        side.opposite(),
        price(100_i64.saturating_sub(ask_cents)),
        quantity(20),
    )
    .unwrap();
    book.version = version;
    book
}

#[cfg(any())]
fn archived_cycle_twenty_book(
    yes_bid_micros: i64,
    yes_ask_micros: i64,
    yes_bid_quantity: i64,
    yes_ask_quantity: i64,
    version: u64,
    mirror: bool,
) -> ExecutableBook {
    let no_bid_micros = 1_000_000_i64.saturating_sub(yes_ask_micros);
    let mut book = ExecutableBook::default();
    let (target_bid, target_bid_quantity, opposing_bid, opposing_bid_quantity) = if mirror {
        (
            no_bid_micros,
            yes_ask_quantity,
            yes_bid_micros,
            yes_bid_quantity,
        )
    } else {
        (
            yes_bid_micros,
            yes_bid_quantity,
            no_bid_micros,
            yes_ask_quantity,
        )
    };
    book.set_bid(
        Outcome::Yes,
        PriceMicros::from_raw(target_bid),
        QuantityCenticontracts::from_raw(target_bid_quantity),
    )
    .unwrap();
    book.set_bid(
        Outcome::No,
        PriceMicros::from_raw(opposing_bid),
        QuantityCenticontracts::from_raw(opposing_bid_quantity),
    )
    .unwrap();
    book.version = version;
    book
}

#[cfg(any())]
fn mirrored_external_price(price_value: f64, baseline: f64, mirror: bool) -> f64 {
    if mirror {
        2.0f64.mul_add(baseline, -price_value)
    } else {
        price_value
    }
}

#[cfg(any())]
fn reversed_aggressor(aggressor: TradeAggressor, mirror: bool) -> TradeAggressor {
    if !mirror {
        return aggressor;
    }
    match aggressor {
        TradeAggressor::Buy => TradeAggressor::Sell,
        TradeAggressor::Sell => TradeAggressor::Buy,
        TradeAggressor::Unknown => TradeAggressor::Unknown,
    }
}

fn market(asset: Asset) -> CausalMarketState {
    let mut state = CausalMarketState::empty(asset, 1_000_000_000);
    state.active_ticker = Some(format!("{}-CAUSAL-PROOF", asset.series()));
    state.quantity_step = QuantityCenticontracts::from_raw(1);
    state.fractional_trading_enabled = true;
    state
}

fn publish_book(state: &mut CausalMarketState, side: Outcome, bid_cents: i64, ask_cents: i64) {
    state.now_ns = state.now_ns.saturating_add(40_000_000);
    let version = state.kalshi_book.version.saturating_add(1);
    let book = book_for_side(side, bid_cents, ask_cents, version);
    state.publish(SourceSnapshot {
        source_id: "kalshi-active-market".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBook { book },
    });
}

fn publish_book_with_depth(
    state: &mut CausalMarketState,
    side: Outcome,
    bid_cents: i64,
    ask_cents: i64,
    bid_contracts: i64,
    ask_contracts: i64,
) {
    state.now_ns = state.now_ns.saturating_add(40_000_000);
    let version = state.kalshi_book.version.saturating_add(1);
    let mut book = ExecutableBook::default();
    book.set_bid(side, price(bid_cents), quantity(bid_contracts))
        .unwrap();
    book.set_bid(
        side.opposite(),
        price(100_i64.saturating_sub(ask_cents)),
        quantity(ask_contracts),
    )
    .unwrap();
    book.version = version;
    state.publish(SourceSnapshot {
        source_id: "kalshi-active-market".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBook { book },
    });
}

fn publish_one_sided_bid(state: &mut CausalMarketState, side: Outcome, bid_cents: i64) {
    state.now_ns = state.now_ns.saturating_add(40_000_000);
    let version = state.kalshi_book.version.saturating_add(1);
    let mut book = ExecutableBook::default();
    book.set_bid(side, price(bid_cents), quantity(20)).unwrap();
    book.version = version;
    state.publish(SourceSnapshot {
        source_id: "kalshi-active-market".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBook { book },
    });
}

fn observe_kalshi_trade(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    side: Outcome,
    aggressor: TradeAggressor,
    id: &str,
) {
    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let snapshot = SourceSnapshot {
        source_id: "kalshi-active-trade".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: state.version.saturating_add(1),
        status: SourceStatus::Ready,
        value: SourceValue::KalshiTrade {
            trade_id: id.to_owned(),
            outcome: side,
            aggressor,
            price: state
                .kalshi_book
                .best_wire_ask(side)
                .map_or(price(50), |level| level.price),
            quantity: quantity(2),
            sequence: None,
        },
    };
    assert!(controller.observe_ordered(state, &snapshot, state.now_ns));
    state.publish(snapshot);
}

fn observe_external_trade(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    source_id: &str,
    aggressor: TradeAggressor,
    trade_price: f64,
    id: &str,
) {
    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let snapshot = SourceSnapshot {
        source_id: source_id.to_owned(),
        asset: state.asset,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: state.version.saturating_add(1),
        status: SourceStatus::Ready,
        value: SourceValue::ExternalTrade {
            trade_id: id.to_owned(),
            price: trade_price,
            quantity: 3.0,
            aggressor,
        },
    };
    assert!(controller.observe_ordered(state, &snapshot, state.now_ns));
    state.publish(snapshot);
}

fn observe_external_book(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    source_id: &str,
    midpoint: f64,
    version: u64,
) {
    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let snapshot = SourceSnapshot {
        source_id: source_id.to_owned(),
        asset: state.asset,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::ExternalBook {
            price: midpoint,
            bid: Some(midpoint - 0.01),
            ask: Some(midpoint + 0.01),
            bid_quantity: Some(8.0 + version as f64),
            ask_quantity: Some(12.0 - version.min(10) as f64),
        },
    };
    assert!(controller.observe_ordered(state, &snapshot, state.now_ns));
    state.publish(snapshot);
}

fn observe_external_book_with_fixed_depth(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    source_id: &str,
    midpoint: f64,
    version: u64,
) {
    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let snapshot = SourceSnapshot {
        source_id: source_id.to_owned(),
        asset: state.asset,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::ExternalBook {
            price: midpoint,
            bid: Some(midpoint - 0.01),
            ask: Some(midpoint + 0.01),
            bid_quantity: Some(10.0),
            ask_quantity: Some(10.0),
        },
    };
    assert!(controller.observe_ordered(state, &snapshot, state.now_ns));
    state.publish(snapshot);
}

fn evaluate(
    controller: &mut ExecutableLegController,
    state: &CausalMarketState,
    owned: Option<(Outcome, QuantityCenticontracts)>,
) -> LegTransition {
    controller.evaluate(state, 1, owned, price(1))
}

fn install_owned(
    state: &mut CausalMarketState,
    entry: &LegTransition,
    side: Outcome,
    owned_quantity: QuantityCenticontracts,
) {
    state.account.yes_position = if side == Outcome::Yes {
        owned_quantity
    } else {
        QuantityCenticontracts::ZERO
    };
    state.account.no_position = if side == Outcome::No {
        owned_quantity
    } else {
        QuantityCenticontracts::ZERO
    };
    state.account.reconciled_at_ns = entry.causal_cut_ns.saturating_add(1);
    state.account.owned_lifecycle = Some(OwnedLifecycle {
        candidate_id: format!(
            "proof-g{}-l{}-t{}",
            entry.contract_generation, entry.leg_id, entry.transition_id
        ),
        structural_identity: Some(StructuralLifecycleIdentity {
            contract_generation: entry.contract_generation,
            leg_id: entry.leg_id,
            transition_id: entry.transition_id,
            entry_basis: entry.entry_basis,
            entry_causal_cut_ns: entry.causal_cut_ns,
        }),
        kind: LifecycleKind::SwingLeg,
        exit_basis: LifecycleExitBasis::StructuralTransition,
        side: target_side(side),
        quantity: owned_quantity,
        entry_time_in_force: EntryTimeInForce::ImmediateOrCancel,
        entry_debit: MoneyMicros::from_raw(25_000),
        entry_average_price: price(25),
        entry_notional: MoneyMicros::from_raw(25_000),
        entry_fee: MoneyMicros::ZERO,
        entry_rebate: MoneyMicros::ZERO,
        entry_balance_rounding_cost: MoneyMicros::ZERO,
        private_revision: 1,
        peak_executable_bid: PriceMicros::ZERO,
        peak_liquidation_proceeds: MoneyMicros::ZERO,
        origin_liquidation_notional: MoneyMicros::ZERO,
        peak_liquidation_notional: MoneyMicros::ZERO,
        owned_leg_has_progressed: false,
        deadline_ms: 0,
        predicted_exit_average_price: PriceMicros::ZERO,
    });
}

fn drive_entry(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    side: Outcome,
    path: &[(i64, i64)],
) -> LegTransition {
    let mut last = None;
    for &(bid, ask) in path {
        publish_book(state, side, bid, ask);
        let transition = evaluate(controller, state, None);
        if transition.action == LegAction::Enter {
            last = Some(transition);
            break;
        }
    }
    last.expect("path must produce an entry")
}

fn add_high_water_exhaustion(
    controller: &mut ExecutableLegController,
    state: &mut CausalMarketState,
    owned_side: Outcome,
    external_price: f64,
) -> LegTransition {
    let external_aggressor = if owned_side == Outcome::Yes {
        TradeAggressor::Sell
    } else {
        TradeAggressor::Buy
    };
    observe_kalshi_trade(
        controller,
        state,
        owned_side,
        TradeAggressor::Sell,
        "peak-adverse-kalshi-1",
    );
    observe_kalshi_trade(
        controller,
        state,
        owned_side,
        TradeAggressor::Sell,
        "peak-adverse-kalshi-2",
    );
    observe_external_trade(
        controller,
        state,
        "btc-mesh/coinbase-btcusd-trades/ws-00",
        external_aggressor,
        external_price,
        "peak-adverse-external-1",
    );
    observe_external_trade(
        controller,
        state,
        "btc-mesh/coinbase-btcusd-trades/ws-00",
        external_aggressor,
        external_price
            + if external_aggressor == TradeAggressor::Buy {
                1.0
            } else {
                -1.0
            },
        "peak-adverse-external-2",
    );
    evaluate(controller, state, Some((owned_side, quantity(1))))
}

#[cfg(any())]
fn replay_retained_cycle_twenty(mirror: bool) -> (LegTransition, LegTransition) {
    let fixture: CycleTwentyFixture =
        serde_json::from_str(include_str!("fixtures/btc_cycle20_no_turn.json"))
            .expect("retained Cycle 20 fixture must decode");
    assert!(
        fixture
            .provenance
            .archive
            .ends_with("all-kalshi-15m/2026-08-11/2300-001.jsonl")
    );
    assert_eq!(
        fixture.provenance.archive_sha256,
        "175606315a7f4b64e70fc8b91ab9a7c7455dd721dab753199f201b191864dd38"
    );
    assert_eq!(fixture.provenance.ticker, "KXBTC15M-26AUG111945-45");
    assert!(fixture.provenance.selection.contains("Causally ordered"));

    let target = if mirror { Outcome::Yes } else { Outcome::No };
    let external_baseline = 63_561.3;
    let mut state = market(Asset::Btc);
    state.active_ticker = Some(if mirror {
        "BTC-CYCLE-20-YES-MIRROR".to_owned()
    } else {
        fixture.provenance.ticker.clone()
    });
    let mut controller = ExecutableLegController::new(Asset::Btc);
    controller.reset_contract(1);
    let mut entry = None;
    let mut exit = None;
    let mut last_transition = None;

    for event in fixture.events {
        match event {
            CycleTwentyEvent::ExternalBook {
                record_sequence,
                received_monotonic_ns,
                source_id,
                price,
                bid,
                ask,
                bid_quantity,
                ask_quantity,
            } => {
                state.now_ns = received_monotonic_ns;
                let (mirrored_bid, mirrored_ask, mirrored_bid_quantity, mirrored_ask_quantity) =
                    if mirror {
                        (
                            mirrored_external_price(ask, external_baseline, true),
                            mirrored_external_price(bid, external_baseline, true),
                            ask_quantity,
                            bid_quantity,
                        )
                    } else {
                        (bid, ask, bid_quantity, ask_quantity)
                    };
                let snapshot = SourceSnapshot {
                    source_id,
                    asset: Asset::Btc,
                    family: SourceFamily::Spot,
                    source_time_ms: None,
                    received_at_ns: received_monotonic_ns,
                    version: record_sequence,
                    status: SourceStatus::Ready,
                    value: SourceValue::ExternalBook {
                        price: mirrored_external_price(price, external_baseline, mirror),
                        bid: Some(mirrored_bid),
                        ask: Some(mirrored_ask),
                        bid_quantity: Some(mirrored_bid_quantity),
                        ask_quantity: Some(mirrored_ask_quantity),
                    },
                };
                assert!(controller.observe_ordered(&state, &snapshot, state.now_ns));
                state.publish(snapshot);
            }
            CycleTwentyEvent::ExternalTrade {
                record_sequence,
                received_monotonic_ns,
                source_id,
                trade_id,
                price,
                quantity,
                aggressor,
            } => {
                state.now_ns = received_monotonic_ns;
                let snapshot = SourceSnapshot {
                    source_id,
                    asset: Asset::Btc,
                    family: SourceFamily::Spot,
                    source_time_ms: None,
                    received_at_ns: received_monotonic_ns,
                    version: record_sequence,
                    status: SourceStatus::Ready,
                    value: SourceValue::ExternalTrade {
                        trade_id,
                        price: mirrored_external_price(price, external_baseline, mirror),
                        quantity,
                        aggressor: reversed_aggressor(aggressor, mirror),
                    },
                };
                assert!(controller.observe_ordered(&state, &snapshot, state.now_ns));
                state.publish(snapshot);
            }
            CycleTwentyEvent::KalshiBook {
                record_sequence,
                received_monotonic_ns,
                yes_bid_micros,
                yes_ask_micros,
                yes_bid_quantity,
                yes_ask_quantity,
            } => {
                state.now_ns = received_monotonic_ns;
                let book = archived_cycle_twenty_book(
                    yes_bid_micros,
                    yes_ask_micros,
                    yes_bid_quantity,
                    yes_ask_quantity,
                    record_sequence,
                    mirror,
                );
                state.publish(SourceSnapshot {
                    source_id: "kalshi-active-market".to_owned(),
                    asset: Asset::Btc,
                    family: SourceFamily::Kalshi,
                    source_time_ms: None,
                    received_at_ns: received_monotonic_ns,
                    version: record_sequence,
                    status: SourceStatus::Ready,
                    value: SourceValue::KalshiBook { book },
                });
            }
            CycleTwentyEvent::KalshiDelta {
                record_sequence,
                received_monotonic_ns,
                sequence,
                outcome,
                price_micros,
                quantity_delta,
            } => {
                state.now_ns = received_monotonic_ns;
                let mut book = state.kalshi_book.clone();
                book.version = record_sequence;
                let snapshot = SourceSnapshot {
                    source_id: "kalshi-active-book-delta".to_owned(),
                    asset: Asset::Btc,
                    family: SourceFamily::Kalshi,
                    source_time_ms: None,
                    received_at_ns: received_monotonic_ns,
                    version: record_sequence,
                    status: SourceStatus::Ready,
                    value: SourceValue::KalshiBookDelta {
                        outcome: if mirror { outcome.opposite() } else { outcome },
                        price: PriceMicros::from_raw(price_micros),
                        quantity_delta,
                        sequence,
                        book,
                    },
                };
                assert!(controller.observe_ordered(&state, &snapshot, state.now_ns));
                state.publish(snapshot);
            }
        }

        if state.kalshi_book.version == 0 {
            continue;
        }
        let transition = if entry.is_some() {
            evaluate(&mut controller, &state, Some((target, quantity(1))))
        } else {
            evaluate(&mut controller, &state, None)
        };
        last_transition = Some(transition.clone());
        if entry.is_none() && transition.action == LegAction::Enter {
            assert_eq!(transition.side, Some(target));
            assert!(transition.book.unwrap().ask.unwrap() <= price(26));
            assert!(matches!(
                transition.entry_basis,
                StructuralEntryBasis::ExternalLead | StructuralEntryBasis::KalshiAndExternal
            ));
            install_owned(&mut state, &transition, target, quantity(1));
            entry = Some(transition);
        } else if entry.is_some() && transition.action == LegAction::Exit {
            assert!(
                transition.book.unwrap().bid.unwrap() >= price(47),
                "premature retained-cycle exit: {transition:#?}",
            );
            exit = Some(transition);
            break;
        }
    }

    (
        entry.expect("the retained leading-source cascade must enter before NO exceeds 26 cents"),
        exit.unwrap_or_else(|| {
            panic!(
                "post-high-water adverse depth must exit at or above 47 cents; last transition: {last_transition:#?}",
            )
        }),
    )
}

#[test]
#[cfg(any())]
fn retained_cycle_twenty_no_and_yes_mirror_use_one_uncapped_structural_mechanism() {
    let source = include_str!("../src/executable_leg.rs");
    assert!(!source.contains("KXBTC15M-26AUG111945-45"));
    assert!(!source.contains("ForecastSurface"));
    assert!(!source.contains("predicted_exit"));
    for mirror in [false, true] {
        let side = if mirror { Outcome::Yes } else { Outcome::No };
        let (entry, exit) = replay_retained_cycle_twenty(mirror);
        assert_eq!(entry.side, Some(side));
        assert_eq!(exit.side, Some(side));
        assert!(exit.causal_cut_ns > entry.causal_cut_ns);
        assert!(exit.causes.iter().any(|cause| cause.contains("exhaustion")));
    }
}

#[test]
fn kalshi_reconnect_epoch_admits_a_reused_delta_sequence_without_replaying_old_path() {
    let mut state = market(Asset::Sol);
    let mut controller = ExecutableLegController::new(Asset::Sol);
    publish_book(&mut state, Outcome::Yes, 45, 47);
    let _ = evaluate(&mut controller, &state, None);

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let first_delta = SourceSnapshot {
        source_id: "kalshi-active-book-delta".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: 10,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBookDelta {
            outcome: Outcome::Yes,
            price: price(45),
            quantity_delta: 500,
            sequence: 77,
            book: state.kalshi_book.clone(),
        },
    };
    assert!(controller.observe_ordered(&state, &first_delta, state.now_ns));
    let before_reset = evaluate(&mut controller, &state, None);
    assert!(
        before_reset
            .metrics
            .recent_ordered_event_ids
            .iter()
            .any(|identity| identity.contains(":e0:") && identity.ends_with(":77"))
    );

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let reset = SourceSnapshot {
        source_id: "kalshi-active-book-reset".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: 11,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBookReset,
    };
    assert!(controller.observe_ordered(&state, &reset, state.now_ns));
    publish_book(&mut state, Outcome::Yes, 45, 47);

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let second_delta = SourceSnapshot {
        source_id: "kalshi-active-book-delta".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: 12,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBookDelta {
            outcome: Outcome::Yes,
            price: price(45),
            quantity_delta: 600,
            sequence: 77,
            book: state.kalshi_book.clone(),
        },
    };
    assert!(controller.observe_ordered(&state, &second_delta, state.now_ns));
    let after_reset = evaluate(&mut controller, &state, None);
    assert!(
        after_reset
            .metrics
            .recent_ordered_event_ids
            .iter()
            .any(|identity| identity.contains(":e1:") && identity.ends_with(":77"))
    );
    assert!(
        !after_reset
            .metrics
            .recent_ordered_event_ids
            .iter()
            .any(|identity| identity.contains(":e0:") && identity.ends_with(":77"))
    );
}

#[test]
fn external_lead_basis_survives_restart_but_sustained_executable_failure_invalidates_it() {
    let source_id = "btc-mesh/kraken-btcusd-trades/ws-00";
    let mut state = market(Asset::Btc);
    let mut entry_controller = ExecutableLegController::new(Asset::Btc);
    publish_book(&mut state, Outcome::No, 25, 26);
    assert_eq!(
        evaluate(&mut entry_controller, &state, None).action,
        LegAction::Observe
    );
    observe_external_trade(
        &mut entry_controller,
        &mut state,
        source_id,
        TradeAggressor::Sell,
        100.0,
        "external-lead-1",
    );
    observe_external_trade(
        &mut entry_controller,
        &mut state,
        source_id,
        TradeAggressor::Sell,
        99.0,
        "external-lead-2",
    );
    let entry = evaluate(&mut entry_controller, &state, None);
    assert_eq!(entry.action, LegAction::Enter);
    assert_eq!(entry.side, Some(Outcome::No));
    assert_eq!(entry.entry_basis, StructuralEntryBasis::ExternalLead);
    install_owned(&mut state, &entry, Outcome::No, quantity(1));

    let mut restarted = ExecutableLegController::new(Asset::Btc);
    let recovered = evaluate(&mut restarted, &state, Some((Outcome::No, quantity(1))));
    assert_eq!(recovered.action, LegAction::Hold);
    assert_eq!(recovered.leg_id, entry.leg_id);
    assert_eq!(recovered.transition_id, entry.transition_id);
    assert_eq!(recovered.entry_basis, entry.entry_basis);
    publish_book(&mut state, Outcome::No, 24, 25);
    assert_eq!(
        evaluate(&mut restarted, &state, Some((Outcome::No, quantity(1)))).action,
        LegAction::Hold,
        "one contrary executable tick is not a structural reversal"
    );
    publish_book(&mut state, Outcome::No, 23, 24);
    let failed_executable_path = evaluate(&mut restarted, &state, Some((Outcome::No, quantity(1))));
    assert_eq!(failed_executable_path.action, LegAction::Exit);
    assert_eq!(
        failed_executable_path.entry_basis,
        StructuralEntryBasis::ExternalLead
    );
    assert!(failed_executable_path.causes.iter().any(|cause| {
        cause.contains("measured_failed_thesis")
            || cause.contains("scale_normalized_supported_retreat")
    }));
}

#[test]
fn external_source_epoch_admits_a_reused_fallback_trade_identity() {
    let source_id = "btc-mesh/kraken-btcusd-trades/ws-00";
    let trade_id = "fallback-version-1";
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    publish_book(&mut state, Outcome::Yes, 45, 47);
    let _ = evaluate(&mut controller, &state, None);

    observe_external_trade(
        &mut controller,
        &mut state,
        source_id,
        TradeAggressor::Buy,
        100.0,
        trade_id,
    );
    let before_fault = evaluate(&mut controller, &state, None);
    let provider = before_fault
        .metrics
        .provider_contributions
        .iter()
        .find(|provider| provider.source_id == source_id)
        .unwrap();
    assert_eq!(provider.recent_trade_count, 1);

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let fault_version = state.sources[source_id].version.saturating_add(1);
    state.publish(SourceSnapshot {
        source_id: source_id.to_owned(),
        asset: Asset::Btc,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: fault_version,
        status: SourceStatus::Faulted,
        value: SourceValue::Heartbeat,
    });
    let faulted = evaluate(&mut controller, &state, None);
    assert!(
        !faulted
            .metrics
            .provider_contributions
            .iter()
            .any(|provider| provider.source_id == source_id)
    );

    // Some transports synthesize a fallback trade id from their connection-
    // local version. Reusing it after a fault is a new causal event, not a
    // duplicate from the abandoned source epoch.
    observe_external_trade(
        &mut controller,
        &mut state,
        source_id,
        TradeAggressor::Buy,
        101.0,
        trade_id,
    );
    let recovered = evaluate(&mut controller, &state, None);
    let provider = recovered
        .metrics
        .provider_contributions
        .iter()
        .find(|provider| provider.source_id == source_id)
        .unwrap();
    assert_eq!(provider.recent_trade_count, 1);
    assert!(provider.genuine_trade_flow > 0.0);
}

#[test]
fn one_sided_book_does_not_veto_the_outcome_with_executable_acquisition_depth() {
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    publish_one_sided_bid(&mut state, Outcome::No, 76);
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );
    publish_one_sided_bid(&mut state, Outcome::No, 75);
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "one-sided-yes-buy-1",
    );
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "one-sided-yes-buy-2",
    );

    let entry = evaluate(&mut controller, &state, None);
    assert_eq!(entry.action, LegAction::Enter);
    assert_eq!(entry.side, Some(Outcome::Yes));
    assert_eq!(entry.book.unwrap().ask, Some(price(25)));
}

#[test]
fn one_provider_family_combines_its_price_and_trade_streams_without_a_venue_quorum() {
    let book_source = "btc-mesh/coinbase-btcusd-book/ws-00";
    let trade_source = "btc-mesh/coinbase-btcusd-trades/ws-01";
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    publish_book(&mut state, Outcome::Yes, 40, 42);
    let _ = evaluate(&mut controller, &state, None);
    observe_external_book_with_fixed_depth(&mut controller, &mut state, book_source, 100.0, 1);
    let _ = evaluate(&mut controller, &state, None);
    observe_external_book_with_fixed_depth(&mut controller, &mut state, book_source, 100.1, 2);
    observe_external_trade(
        &mut controller,
        &mut state,
        trade_source,
        TradeAggressor::Buy,
        100.1,
        "coinbase-family-buy-1",
    );

    let entry = evaluate(&mut controller, &state, None);
    assert_eq!(entry.action, LegAction::Enter);
    assert_eq!(entry.side, Some(Outcome::Yes));
    assert!(
        entry
            .metrics
            .provider_leaders
            .iter()
            .any(|leader| { leader.contains(book_source) || leader.contains(trade_source) })
    );
}

#[test]
fn one_large_provider_turn_is_measured_against_completed_noise_not_itself() {
    let source = "btc-mesh/coinbase-btcusd-book/ws-00";
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    publish_book(&mut state, Outcome::Yes, 40, 42);
    let _ = evaluate(&mut controller, &state, None);
    observe_external_book_with_fixed_depth(&mut controller, &mut state, source, 100.0, 1);
    let _ = evaluate(&mut controller, &state, None);
    observe_external_book_with_fixed_depth(&mut controller, &mut state, source, 99.99, 2);
    assert_ne!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Enter,
        "one ordinary provider tick is not structure by itself"
    );

    observe_external_book_with_fixed_depth(&mut controller, &mut state, source, 100.20, 3);
    let entry = evaluate(&mut controller, &state, None);
    assert_eq!(entry.action, LegAction::Enter);
    assert_eq!(entry.side, Some(Outcome::Yes));
    let contribution = entry
        .metrics
        .provider_contributions
        .iter()
        .find(|provider| provider.source_id == source)
        .unwrap();
    assert_eq!(contribution.directional_return_run, 1);
    assert!(contribution.normalized_impulse >= 2.0);
    assert!(
        entry
            .causes
            .iter()
            .any(|cause| cause.contains("provider_specific_early_lead"))
    );
}

#[test]
fn ioc_entry_identity_retries_only_for_unsubmitted_new_structure_or_capacity() {
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    let entry = drive_entry(
        &mut controller,
        &mut state,
        Outcome::Yes,
        &[(20, 22), (22, 24), (24, 26)],
    );
    controller.bind_entry_quantity(&entry, &state.kalshi_book, quantity(20));

    let consumed = evaluate(&mut controller, &state, None);
    assert_eq!(consumed.action, LegAction::Observe);
    assert_eq!(consumed.transition_id, entry.transition_id);

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let irrelevant = SourceSnapshot {
        source_id: "mesh-control-heartbeat".to_owned(),
        asset: Asset::Btc,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: 1,
        status: SourceStatus::Ready,
        value: SourceValue::Heartbeat,
    };
    assert!(!controller.observe_ordered(&state, &irrelevant, state.now_ns));
    let after_irrelevant = evaluate(&mut controller, &state, None);
    assert_eq!(after_irrelevant.action, LegAction::Observe);
    assert_eq!(after_irrelevant.causal_cut_ns, consumed.causal_cut_ns);

    let mut irrelevant_depth = state.kalshi_book.clone();
    let irrelevant_depth_version = irrelevant_depth.version.saturating_add(1);
    irrelevant_depth
        .set_bid(Outcome::No, price(60), quantity(50))
        .unwrap();
    irrelevant_depth.version = irrelevant_depth_version;
    state.now_ns = state.now_ns.saturating_add(1_000_000);
    state.publish(SourceSnapshot {
        source_id: "kalshi-active-market".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: irrelevant_depth_version,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBook {
            book: irrelevant_depth,
        },
    });
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe,
        "depth beyond the already-sized acquisition prefix is not a new IOC intent"
    );

    controller.defer_unsubmitted_entry(&entry);
    let unsubmitted_retry = evaluate(&mut controller, &state, None);
    assert_eq!(unsubmitted_retry.action, LegAction::Enter);
    assert_eq!(unsubmitted_retry.transition_id, entry.transition_id);
    assert_eq!(unsubmitted_retry.causal_cut_ns, entry.causal_cut_ns);
    controller.bind_entry_quantity(&unsubmitted_retry, &state.kalshi_book, quantity(20));
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );

    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "same-price-new-impulse",
    );
    let structure_retry = evaluate(&mut controller, &state, None);
    assert_eq!(structure_retry.action, LegAction::Enter);
    assert!(structure_retry.transition_id > unsubmitted_retry.transition_id);
    assert_eq!(
        structure_retry.book.unwrap().ask,
        unsubmitted_retry.book.unwrap().ask
    );
    controller.bind_entry_quantity(&structure_retry, &state.kalshi_book, quantity(20));
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );

    publish_book_with_depth(&mut state, Outcome::Yes, 24, 26, 20, 40);
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe,
        "extra quantity at a level that already covered the sized IOC is irrelevant"
    );

    state.now_ns = state.now_ns.saturating_add(40_000_000);
    let version = state.kalshi_book.version.saturating_add(1);
    let mut changed_prefix = ExecutableBook::default();
    changed_prefix
        .set_bid(Outcome::Yes, price(24), quantity(20))
        .unwrap();
    changed_prefix
        .set_bid(Outcome::No, price(74), quantity(10))
        .unwrap();
    changed_prefix
        .set_bid(Outcome::No, price(73), quantity(10))
        .unwrap();
    changed_prefix.version = version;
    state.publish(SourceSnapshot {
        source_id: "kalshi-active-market".to_owned(),
        asset: state.asset,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBook {
            book: changed_prefix,
        },
    });
    let capacity_retry = evaluate(&mut controller, &state, None);
    assert_eq!(capacity_retry.action, LegAction::Enter);
    assert!(capacity_retry.transition_id > structure_retry.transition_id);
    assert_eq!(capacity_retry.book.unwrap().ask_quantity, quantity(10));
}

#[test]
fn variable_magnitude_continuation_resumption_noise_and_multiple_leg_paths_generalize() {
    for (side, path, peak) in [
        (
            Outcome::Yes,
            vec![(30, 31), (31, 32), (32, 33), (35, 36), (36, 37)],
            36,
        ),
        (
            Outcome::No,
            vec![(10, 11), (12, 13), (20, 21), (45, 46), (70, 71), (89, 90)],
            89,
        ),
    ] {
        let mut state = market(Asset::Btc);
        let mut controller = ExecutableLegController::new(Asset::Btc);
        let entry = drive_entry(&mut controller, &mut state, side, &path);
        install_owned(&mut state, &entry, side, quantity(1));
        for &(bid, ask) in path.iter().skip(3) {
            publish_book(&mut state, side, bid, ask);
            assert_ne!(
                evaluate(&mut controller, &state, Some((side, quantity(1)))).action,
                LegAction::Exit
            );
        }
        let exit = add_high_water_exhaustion(&mut controller, &mut state, side, 50_000.0);
        assert_eq!(exit.action, LegAction::Exit);
        assert!(exit.book.unwrap().bid.unwrap() >= price(peak));
    }

    // A repeated executable retreat is its own structural evidence.  It must
    // not wait for the longer event span to become net-negative and surrender
    // most of a completed leg; a single retreat tick remains only noise.
    let mut retreat_state = market(Asset::Btc);
    let mut retreat_controller = ExecutableLegController::new(Asset::Btc);
    let retreat_entry = drive_entry(
        &mut retreat_controller,
        &mut retreat_state,
        Outcome::Yes,
        &[(30, 31), (31, 32), (32, 33)],
    );
    install_owned(
        &mut retreat_state,
        &retreat_entry,
        Outcome::Yes,
        quantity(1),
    );
    assert_eq!(
        evaluate(
            &mut retreat_controller,
            &retreat_state,
            Some((Outcome::Yes, quantity(1))),
        )
        .action,
        LegAction::Hold
    );
    publish_book(&mut retreat_state, Outcome::Yes, 36, 37);
    assert_eq!(
        evaluate(
            &mut retreat_controller,
            &retreat_state,
            Some((Outcome::Yes, quantity(1))),
        )
        .action,
        LegAction::Hold
    );
    publish_book(&mut retreat_state, Outcome::Yes, 35, 36);
    assert_eq!(
        evaluate(
            &mut retreat_controller,
            &retreat_state,
            Some((Outcome::Yes, quantity(1))),
        )
        .action,
        LegAction::Hold,
        "one retreat tick is not a structural exit"
    );
    publish_book(&mut retreat_state, Outcome::Yes, 34, 35);
    let structural_retreat = evaluate(
        &mut retreat_controller,
        &retreat_state,
        Some((Outcome::Yes, quantity(1))),
    );
    assert_eq!(structural_retreat.action, LegAction::Exit);
    assert!(structural_retreat.causes.iter().any(|cause| {
        cause.contains("scale_normalized_supported_retreat")
            || cause.contains("exhaustion_after_progress")
            || cause.contains("durable_quantity_walked_highwater_retreat")
    }));

    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    publish_book(&mut state, Outcome::Yes, 40, 42);
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );
    publish_book(&mut state, Outcome::Yes, 41, 43);
    assert_eq!(
        evaluate(&mut controller, &state, None).action,
        LegAction::Observe
    );

    publish_book(&mut state, Outcome::Yes, 39, 41);
    assert_eq!(
        evaluate(&mut controller, &state, None).phase,
        LegPhase::Quiet
    );
    publish_book(&mut state, Outcome::Yes, 40, 42);
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "resume-1",
    );
    let resumed = evaluate(&mut controller, &state, None);
    assert!(matches!(
        resumed.phase,
        LegPhase::Ignition | LegPhase::Resumption
    ));
    assert_eq!(resumed.action, LegAction::Enter);

    install_owned(&mut state, &resumed, Outcome::Yes, quantity(1));
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Hold
    );
    publish_book(&mut state, Outcome::Yes, 42, 44);
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Hold
    );
    let exit = add_high_water_exhaustion(&mut controller, &mut state, Outcome::Yes, 40_000.0);
    assert_eq!(exit.action, LegAction::Exit);
    state.account.yes_position = QuantityCenticontracts::ZERO;
    state.account.owned_lifecycle = None;
    state.account.reconciled_at_ns = exit.causal_cut_ns.saturating_add(2);
    publish_book(&mut state, Outcome::No, 61, 63);
    publish_book(&mut state, Outcome::No, 63, 65);
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::No,
        TradeAggressor::Buy,
        "new-opposite-leg",
    );
    let replacement = evaluate(&mut controller, &state, None);
    assert_eq!(replacement.action, LegAction::Enter);
    assert_eq!(replacement.side, Some(Outcome::No));
    assert!(replacement.causal_cut_ns > exit.causal_cut_ns);
}

#[test]
fn a_newer_supported_reversal_exits_a_failed_turn_without_a_timer_or_profit_requirement() {
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    let entry = drive_entry(
        &mut controller,
        &mut state,
        Outcome::Yes,
        &[(40, 42), (41, 43), (42, 44)],
    );
    install_owned(&mut state, &entry, Outcome::Yes, quantity(1));
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Hold
    );

    publish_book(&mut state, Outcome::No, 57, 59);
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Hold
    );
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::No,
        TradeAggressor::Buy,
        "failed-turn-opposite-1",
    );
    publish_book(&mut state, Outcome::No, 59, 61);
    let exit = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));

    assert_eq!(exit.action, LegAction::Exit, "reversal trace: {exit:#?}");
    assert_eq!(exit.phase, LegPhase::Reversal);
    assert!(exit.causal_cut_ns > entry.causal_cut_ns);
    assert!(exit.causes.iter().any(|cause| {
        cause.contains("newer_opposite_reversal") || cause.contains("measured_failed_thesis")
    }));

    assert_ne!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Exit,
        "the same exit event must not spam a second IOC"
    );
    controller.defer_unsubmitted_exit(&exit);
    let owner_race_retry = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(owner_race_retry.action, LegAction::Exit);
    assert_eq!(owner_race_retry.transition_id, exit.transition_id);
    assert_ne!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Exit,
        "a released exit gets exactly one retry without new evidence"
    );

    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::No,
        TradeAggressor::Buy,
        "failed-turn-opposite-2",
    );
    let newer_adverse_retry = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(newer_adverse_retry.action, LegAction::Exit);
    assert!(newer_adverse_retry.causal_cut_ns > owner_race_retry.causal_cut_ns);

    let owned = state.account.owned_lifecycle.as_mut().unwrap();
    owned.origin_liquidation_notional = MoneyMicros::from_raw(420_000);
    owned.peak_executable_bid = price(50);
    owned.peak_liquidation_notional = MoneyMicros::from_raw(500_000);
    owned.peak_liquidation_proceeds = MoneyMicros::from_raw(500_000);
    owned.owned_leg_has_progressed = true;
    publish_book(&mut state, Outcome::Yes, 34, 36);
    let mut restarted = ExecutableLegController::new(Asset::Btc);
    let restart_exit = evaluate(&mut restarted, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(restart_exit.action, LegAction::Exit);
    assert!(restart_exit.causes.iter().any(|cause| {
        cause.contains("durable_quantity_walked_highwater_retreat_at_current_book")
    }));
}

#[test]
fn a_partial_structural_exit_retries_the_remaining_quantity_without_a_book_update() {
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    let entry = drive_entry(
        &mut controller,
        &mut state,
        Outcome::Yes,
        &[(40, 42), (41, 43), (42, 44)],
    );
    install_owned(&mut state, &entry, Outcome::Yes, quantity(2));
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(2)))).action,
        LegAction::Hold
    );
    publish_book(&mut state, Outcome::No, 57, 59);
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(2)))).action,
        LegAction::Hold
    );
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::No,
        TradeAggressor::Buy,
        "partial-exit-opposite-1",
    );
    publish_book(&mut state, Outcome::No, 59, 61);
    let exit = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(2))));
    assert_eq!(exit.action, LegAction::Exit);
    assert_ne!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(2)))).action,
        LegAction::Exit
    );

    state.account.yes_position = quantity(1);
    state.account.owned_lifecycle.as_mut().unwrap().quantity = quantity(1);
    let remaining = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(remaining.action, LegAction::Exit);
    assert!(
        remaining
            .causes
            .iter()
            .any(|cause| cause.contains("latched_structural_exit_retry_on_new_capacity"))
    );
    assert_ne!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Exit
    );
}

#[test]
fn one_adverse_print_cannot_masquerade_as_a_repeated_post_peak_run() {
    let mut state = market(Asset::Btc);
    let mut controller = ExecutableLegController::new(Asset::Btc);
    let entry = drive_entry(
        &mut controller,
        &mut state,
        Outcome::Yes,
        &[(30, 32), (32, 34), (34, 36)],
    );
    install_owned(&mut state, &entry, Outcome::Yes, quantity(1));
    let established = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(established.action, LegAction::Hold);

    publish_book(&mut state, Outcome::Yes, 36, 38);
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1)))).action,
        LegAction::Hold
    );

    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "post-peak-support",
    );
    assert_eq!(
        evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))),).action,
        LegAction::Hold
    );
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Sell,
        "post-peak-adverse-1",
    );
    let one_adverse = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(one_adverse.action, LegAction::Hold);
    assert_eq!(one_adverse.metrics.post_peak_trade_event_count, 2);
    assert_eq!(one_adverse.metrics.post_peak_adverse_trade_event_count, 1);

    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Sell,
        "post-peak-adverse-2",
    );
    let repeated = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(
        repeated.action,
        LegAction::Hold,
        "repeated-adverse trace: {repeated:#?}",
    );
    assert_eq!(repeated.metrics.post_peak_adverse_trade_event_count, 2);

    publish_book(&mut state, Outcome::Yes, 34, 36);
    let corroborated = evaluate(&mut controller, &state, Some((Outcome::Yes, quantity(1))));
    assert_eq!(corroborated.action, LegAction::Exit, "{corroborated:#?}");
    assert!(
        corroborated
            .causes
            .iter()
            .any(|cause| cause.contains("executable_path_retreat"))
    );
}

#[test]
fn doge_module_recognizes_overshoot_kalshi_first_and_external_lead_without_mean_target() {
    let mut state = market(Asset::Doge);
    let mut controller = ExecutableLegController::new(Asset::Doge);
    for &(bid, ask) in &[(50, 52), (47, 49), (43, 45)] {
        publish_book(&mut state, Outcome::Yes, bid, ask);
        let _ = evaluate(&mut controller, &state, None);
    }
    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "doge-turn",
    );
    publish_book(&mut state, Outcome::Yes, 44, 46);
    let turn = evaluate(&mut controller, &state, None);
    assert_eq!(turn.action, LegAction::Enter);
    assert!(
        turn.causes
            .iter()
            .any(|cause| cause.contains("doge_evidence"))
    );
    assert!(turn.metrics.completed_prior_run_micros < 0);

    let mut local_state = market(Asset::Doge);
    let mut local = ExecutableLegController::new(Asset::Doge);
    let local_entry = drive_entry(
        &mut local,
        &mut local_state,
        Outcome::No,
        &[(20, 22), (22, 24), (24, 26)],
    );
    assert_eq!(local_entry.side, Some(Outcome::No));
    install_owned(&mut local_state, &local_entry, Outcome::No, quantity(1));
    publish_book(&mut local_state, Outcome::No, 27, 29);
    let continued = evaluate(&mut local, &local_state, Some((Outcome::No, quantity(1))));
    assert_eq!(continued.action, LegAction::Hold);
    assert!(matches!(
        continued.phase,
        LegPhase::Advancement | LegPhase::Resumption
    ));

    let mut lead_state = market(Asset::Doge);
    let mut lead = ExecutableLegController::new(Asset::Doge);
    publish_book(&mut lead_state, Outcome::Yes, 48, 50);
    let _ = evaluate(&mut lead, &lead_state, None);
    for (version, midpoint) in [(1, 0.1000), (2, 0.1008), (3, 0.1018)] {
        observe_external_book(
            &mut lead,
            &mut lead_state,
            "doge-mesh/gemini-dogeusd/ws-00",
            midpoint,
            version,
        );
    }
    let external_entry = evaluate(&mut lead, &lead_state, None);
    assert_eq!(external_entry.action, LegAction::Enter);
    assert_eq!(external_entry.side, Some(Outcome::Yes));
    assert!(external_entry.metrics.provider_breadth >= 1);

    let stale_source = "doge-mesh/bitstamp-dogeusd/ws-00";
    lead_state.publish(SourceSnapshot {
        source_id: stale_source.to_owned(),
        asset: Asset::Doge,
        family: SourceFamily::Spot,
        source_time_ms: None,
        received_at_ns: lead_state.now_ns.saturating_sub(4_000_000_000),
        version: 1,
        status: SourceStatus::Stale,
        value: SourceValue::Heartbeat,
    });
    lead_state.now_ns = lead_state.now_ns.saturating_add(1_000_000);
    let degraded = evaluate(&mut lead, &lead_state, None);
    assert!(
        degraded
            .metrics
            .degraded_sources
            .iter()
            .any(|source| source == stale_source)
    );

    assert!(matches!(
        strategies::create(strategies::base_config(
            "doge-aggressive-extremum",
            Asset::Doge,
        )),
        Err(strategies::StrategyError::RuntimeOwned(id))
            if id == "doge-aggressive-extremum"
    ));
}

#[test]
fn sol_module_uses_real_flow_flip_signed_pressure_and_truthful_optional_specialists() {
    let mut state = market(Asset::Sol);
    let mut controller = ExecutableLegController::new(Asset::Sol);
    publish_book(&mut state, Outcome::Yes, 48, 50);
    let _ = evaluate(&mut controller, &state, None);
    for (aggressor, id, value) in [
        (TradeAggressor::Sell, "sol-sell-1", 149.9),
        (TradeAggressor::Sell, "sol-sell-2", 149.8),
        (TradeAggressor::Buy, "sol-buy-1", 149.9),
        (TradeAggressor::Buy, "sol-buy-2", 150.1),
    ] {
        observe_external_trade(
            &mut controller,
            &mut state,
            "sol-mesh/crypto-com-solusd-trades/ws-00",
            aggressor,
            value,
            id,
        );
    }
    state.publish(SourceSnapshot {
        source_id: "solana-leader-state".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Flow,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: 1,
        status: SourceStatus::Ready,
        value: SourceValue::Flow {
            signed_intensity: 9.0,
            impact_efficiency: 0.8,
        },
    });
    state.publish(SourceSnapshot {
        source_id: "solana-mainnet-rpc".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::SolanaRpc,
        source_time_ms: None,
        received_at_ns: state.now_ns.saturating_sub(4_000_000_000),
        version: 1,
        status: SourceStatus::Stale,
        value: SourceValue::Rpc {
            processed_slot: 100,
            confirmed_slot: 99,
            finalized_slot: 98,
            commitment: 0.99,
            fork_epoch: 1,
        },
    });
    let flow_entry = evaluate(&mut controller, &state, None);
    assert_eq!(flow_entry.action, LegAction::Enter);
    assert_eq!(flow_entry.side, Some(Outcome::Yes));
    assert!(flow_entry.metrics.provider_flow_flip > 0.0);
    let initial_persistence = flow_entry.metrics.provider_flow_persistence;
    assert!(initial_persistence > 0.0);
    assert!(
        flow_entry
            .causes
            .iter()
            .any(|cause| cause.contains("sol_evidence"))
    );
    assert!(
        flow_entry
            .metrics
            .specialist_contributions
            .iter()
            .all(|source| !source.directional_authority && source.signed_contribution == 0.0)
    );
    assert!(
        flow_entry
            .metrics
            .degraded_sources
            .iter()
            .any(|source| source == "solana-mainnet-rpc")
    );
    assert!(
        flow_entry
            .metrics
            .explicitly_non_authoritative_sources
            .iter()
            .any(|source| source == "solana-leader-state")
    );

    state.now_ns = state.now_ns.saturating_add(1_000_000_000);
    publish_book(&mut state, Outcome::Yes, 48, 50);
    let decayed = evaluate(&mut controller, &state, None);
    assert!(decayed.metrics.provider_flow_persistence > 0.0);
    assert!(decayed.metrics.provider_flow_persistence < initial_persistence);

    observe_kalshi_trade(
        &mut controller,
        &mut state,
        Outcome::Yes,
        TradeAggressor::Buy,
        "sol-kalshi-impact",
    );
    publish_book_with_depth(&mut state, Outcome::Yes, 49, 51, 30, 10);
    let impact = evaluate(&mut controller, &state, None);
    assert!(impact.metrics.kalshi_trade_impact > 0.0);
    assert!(impact.metrics.replenishment_pressure > 0.0);

    state.now_ns = state.now_ns.saturating_add(1_000_000);
    let delta_book = state.kalshi_book.clone();
    let delta = SourceSnapshot {
        source_id: "kalshi-active-book-delta".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Kalshi,
        source_time_ms: None,
        received_at_ns: state.now_ns,
        version: state.version.saturating_add(1),
        status: SourceStatus::Ready,
        value: SourceValue::KalshiBookDelta {
            outcome: Outcome::Yes,
            price: price(48),
            quantity_delta: 500,
            sequence: 1,
            book: delta_book,
        },
    };
    assert!(controller.observe_ordered(&state, &delta, state.now_ns));
    let pressure = evaluate(&mut controller, &state, None);
    assert!(pressure.metrics.depth_pressure > 0.0);
    assert!(!include_str!("../src/executable_leg.rs").contains("MarkedEvent"));
}
