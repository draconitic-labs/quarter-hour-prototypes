mod common {
    pub mod phase1;
}

use std::{sync::Arc, thread};

use chrono::{TimeZone, Utc};
use kalshi_hype_dual_momentum_bot::{
    account::{AccountAction, ActionAuthorization, RiskEffect},
    causal_event::{
        CausalEnvelope, CausalEventType, Continuity, ContinuityState as CausalContinuity,
        Provenance,
    },
    circular_history::CircularHistory,
    config::BotConfig,
    domain::{
        AccountPosition, AccountTargetVersion, BenchmarkObservation, BenchmarkReplicaObservation,
        CancelRequested, ContinuityState, ContractSide, EventMetadata, EventPriority, FillUpdate,
        KalshiBookState, KalshiMarketDefinition, NativeMetric, NormalizedEvent,
        NormalizedEventKind, OrderAction, OrderStatus, OwnOrderUpdate, PriceLevel,
        SourceHealthEvent, SourceHealthState, SourceRole, TimerEvent,
    },
    ingest::{providers::parse_kalshi_own_order, IngestPayload, Level},
    intent_contract::{
        build_multi_flip_trace, build_reference_cycle, ContextEvidenceKind, IntentContract,
        LegDirection, ReferenceCycleStep, ResumedContinuationLabel,
    },
    risk::{CapabilityDecision, CapabilityGuard},
    state::{BotState, VersionedStateStore},
};
use rust_decimal::{prelude::Signed, Decimal};
use serde_json::json;
use uuid::Uuid;

use common::phase1::contract;

fn metadata(source: &str, roles: Vec<SourceRole>, monotonic_ns: u64) -> EventMetadata {
    EventMetadata {
        event_id: Uuid::new_v4(),
        source_id: source.into(),
        connection_id: format!("{source}-fixture"),
        priority: EventPriority::Critical,
        roles,
        source_time: None,
        exchange_time: None,
        receive_time: Utc
            .timestamp_millis_opt(1_710_000_000_000 + monotonic_ns as i64)
            .unwrap(),
        receive_unix_ns: 1_710_000_000_000_000_000 + monotonic_ns,
        monotonic_ns,
        sequence: Some(monotonic_ns),
        continuity: ContinuityState::Continuous,
        queue_age_ms: 0,
        parents: Vec::new(),
        schema_version: 1,
    }
}

fn event(
    source: &str,
    roles: Vec<SourceRole>,
    ns: u64,
    kind: NormalizedEventKind,
) -> NormalizedEvent {
    NormalizedEvent {
        metadata: metadata(source, roles, ns),
        kind,
    }
}

fn causal_event(
    source: &str,
    roles: Vec<SourceRole>,
    ns: u64,
    event_type: CausalEventType,
    instrument: &str,
    payload: IngestPayload,
) -> NormalizedEvent {
    let metadata = metadata(source, roles, ns);
    NormalizedEvent {
        kind: NormalizedEventKind::CausalIngress(CausalEnvelope {
            event_id: format!("{source}-{ns}"),
            source_id: source.into(),
            instrument: instrument.into(),
            connection_generation: 1,
            provider_time: Some(
                Utc.timestamp_millis_opt(1_710_000_000_000 + ns as i64)
                    .unwrap(),
            ),
            exchange_time: None,
            local_receive_wall: metadata.receive_time,
            local_receive_monotonic_ns: ns,
            sequence: Some(ns),
            update_id: Some(ns.to_string()),
            parser_version: "phase2-v1".into(),
            schema_version: 1,
            event_type,
            continuity: Continuity {
                state: CausalContinuity::Continuous,
                expected_next_sequence: Some(ns + 1),
                observed_sequence: Some(ns),
                skipped_versions: 0,
            },
            provenance: Provenance {
                raw_frame_sha256: format!("sha-{source}-{ns}"),
                parent_event_ids: Vec::new(),
                parent_available_monotonic_ns: Vec::new(),
                derived_compute_ns: 0,
            },
            payload,
        }),
        metadata,
    }
}

fn snapshot_payload(instrument: &str, bid: i64, ask: i64) -> IngestPayload {
    IngestPayload::BookSnapshot {
        instrument: instrument.into(),
        bids: vec![Level {
            price: Decimal::new(bid, 2),
            quantity: Decimal::TEN,
        }],
        asks: vec![Level {
            price: Decimal::new(ask, 2),
            quantity: Decimal::TEN,
        }],
        checksum: Some(format!("{instrument}-snapshot")),
    }
}

#[test]
fn named_causal_sources_mutate_only_their_owned_state() {
    let mut state = BotState::new();
    state.apply(&causal_event(
        "kalshi_discovery",
        vec![SourceRole::KalshiMarket],
        1,
        CausalEventType::Discovery,
        "KXHYPE15M",
        IngestPayload::MarketDiscovery {
            series_ticker: "KXHYPE15M".into(),
            event_ticker: "E".into(),
            market_ticker: "M".into(),
            rule_text: "YES if the official final average meets the strike".into(),
            open_time: "2026-08-12T18:00:00Z".into(),
            close_time: "2026-08-12T18:15:00Z".into(),
        },
    ));
    state.apply(&causal_event(
        "kalshi_book",
        vec![SourceRole::KalshiMarket],
        2,
        CausalEventType::BookSnapshot,
        "M",
        snapshot_payload("M", 45, 55),
    ));
    assert_eq!(state.kalshi_executable.probability_history.len(), 1);

    let mut duplicate = causal_event(
        "kalshi_book",
        vec![SourceRole::KalshiMarket],
        3,
        CausalEventType::BookSnapshot,
        "M",
        snapshot_payload("M", 40, 60),
    );
    let NormalizedEventKind::CausalIngress(envelope) = &mut duplicate.kind else {
        unreachable!()
    };
    envelope.continuity.state = CausalContinuity::Duplicate;
    state.apply(&duplicate);
    assert!(state.kalshi_executable.synchronized);
    assert_eq!(state.kalshi_executable.probability_history.len(), 1);
    assert_eq!(state.kalshi_level(), Some(Decimal::new(50, 2)));

    state.apply(&causal_event(
        "coinbase",
        vec![SourceRole::ConstituentBook],
        4,
        CausalEventType::BookSnapshot,
        "HYPE-USD",
        snapshot_payload("HYPE-USD", 4200, 4210),
    ));
    assert_eq!(state.constituents.len(), 1);
    assert_eq!(state.kalshi_executable.probability_history.len(), 1);
    assert!(state.official_benchmark.raw_history.is_empty());
    assert!(state.benchmark_replica.history.is_empty());

    state.apply(&causal_event(
        "official",
        vec![SourceRole::OfficialBenchmark],
        5,
        CausalEventType::Benchmark,
        "HYPEUSD_RTI",
        IngestPayload::Benchmark {
            product_id: "HYPEUSD_RTI".into(),
            raw_value: Decimal::new(4205, 2),
            trailing_average: Decimal::new(4204, 2),
            trailing_count: 3,
            final_minute_average: None,
            final_minute_count: None,
        },
    ));
    assert_eq!(state.official_benchmark.raw_history.len(), 1);
    assert!(state.benchmark_replica.history.is_empty());
    assert_eq!(state.constituents.len(), 1);

    state.apply(&event(
        "benchmark_replica",
        Vec::new(),
        6,
        NormalizedEventKind::BenchmarkReplica(BenchmarkReplicaObservation {
            value: Decimal::new(4206, 2),
            parent_event_ids: vec!["coinbase-3".into()],
        }),
    ));
    assert_eq!(state.official_benchmark.raw_history.len(), 1);
    assert_eq!(state.benchmark_replica.history.len(), 1);
    assert_eq!(state.benchmark_replica.parent_event_ids, vec!["coinbase-3"]);

    state.apply(&causal_event(
        "hl_spot",
        vec![SourceRole::NativeProtocol, SourceRole::PriceDiscoveryLeader],
        7,
        CausalEventType::BookSnapshot,
        "@107",
        snapshot_payload("@107", 4198, 4202),
    ));
    state.apply(&causal_event(
        "hl_perp",
        vec![SourceRole::Derivatives, SourceRole::PriceDiscoveryLeader],
        8,
        CausalEventType::BookSnapshot,
        "HYPE",
        snapshot_payload("HYPE", 4199, 4203),
    ));
    state.apply(&causal_event(
        "independent_probability",
        vec![SourceRole::IndependentProbability],
        9,
        CausalEventType::Ticker,
        "OTHER-MARKET",
        IngestPayload::Ticker {
            instrument: "OTHER-MARKET".into(),
            bid: Decimal::new(40, 2),
            ask: Decimal::new(44, 2),
            last: Decimal::new(42, 2),
        },
    ));
    assert!(state.native_spot.is_some());
    assert!(state.native_perpetual.is_some());
    assert_eq!(state.optional_probability.history.len(), 1);
    assert_eq!(state.official_benchmark.raw_history.len(), 1);
    assert_eq!(state.benchmark_replica.history.len(), 1);
}

#[test]
fn exact_contract_generation_and_predecessor_account_remain_separate() {
    let mut state = BotState::new();
    let current = contract(0);
    let current_ticker = current.market_ticker.clone();
    state.apply(&event(
        "contract_registry",
        vec![SourceRole::KalshiMarket],
        1,
        NormalizedEventKind::ContractGeneration(current.clone()),
    ));
    assert_eq!(state.current_market_ticker(), Some(current_ticker.as_str()));
    let definition = state.market_definition().unwrap();
    assert_eq!(definition.rule_hash, current.rule.sha256);
    assert_eq!(definition.benchmark_product_id, "HYPEUSD_RTI");
    assert_eq!(definition.strike, Decimal::new(421250, 4));
    assert!(definition.tradable);

    state.apply(&event(
        "position",
        vec![SourceRole::KalshiAccount],
        2,
        NormalizedEventKind::AccountPosition(AccountPosition {
            market_ticker: current_ticker.clone(),
            signed_contracts: Decimal::from(2),
            realized_pnl_dollars: Decimal::ZERO,
        }),
    ));
    let mut next = contract(1);
    next.lifecycle.status = "open".into();
    next.exchange.market_status = "active".into();
    let next_ticker = next.market_ticker.clone();
    state.apply(&event(
        "contract_registry",
        vec![SourceRole::KalshiMarket],
        3,
        NormalizedEventKind::ContractGeneration(next),
    ));
    assert_eq!(state.current_market_ticker(), Some(next_ticker.as_str()));
    assert!(state.account_truth.market_ticker.is_none());
    assert_eq!(
        state.predecessor_account_truth[&current_ticker].net_directional,
        Decimal::from(2)
    );

    state.apply(&event(
        "late_predecessor_fill",
        vec![SourceRole::KalshiAccount],
        4,
        NormalizedEventKind::Fill(FillUpdate {
            fill_id: "late-old-fill".into(),
            order_id: "old-order".into(),
            market_ticker: current_ticker.clone(),
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            price_dollars: Decimal::new(50, 2),
            quantity: Decimal::ONE,
            fee_dollars: Decimal::new(1, 2),
        }),
    ));
    assert!(state.account_truth.market_ticker.is_none());
    assert_eq!(
        state.predecessor_account_truth[&current_ticker].gross_yes,
        Decimal::from(3)
    );
}

#[test]
fn histories_are_ordered_fixed_capacity_and_do_not_grow_after_full() {
    let mut history = CircularHistory::with_capacity(3);
    history.push(1);
    history.push(2);
    history.push(3);
    let allocation = history.allocated_capacity();
    for value in 4..10_000 {
        history.push(value);
        assert_eq!(history.allocated_capacity(), allocation);
    }
    assert_eq!(history.capacity(), 3);
    assert_eq!(history.len(), 3);
    assert_eq!(
        history.iter().copied().collect::<Vec<_>>(),
        vec![9_997, 9_998, 9_999]
    );

    let state_source =
        std::fs::read_to_string(format!("{}/src/state.rs", env!("CARGO_MANIFEST_DIR"))).unwrap();
    assert!(!state_source.contains("median_latest_book_mid"));
    assert!(!state_source.contains("external_books"));
    assert!(!state_source.contains(".drain("));
}

fn account_sequence(order_first: bool) -> BotState {
    let mut state = BotState::new();
    let target = AccountTargetVersion {
        market_ticker: "M".into(),
        target_version: 7,
        transition_id: "transition-7".into(),
        signed_contracts: Decimal::from(3),
    };
    state.apply(&event(
        "controller",
        vec![SourceRole::KalshiAccount],
        1,
        NormalizedEventKind::AccountTarget(target),
    ));
    let order = OwnOrderUpdate {
        order_id: "o1".into(),
        client_order_id: "c1".into(),
        market_ticker: "M".into(),
        contract_side: ContractSide::Yes,
        action: OrderAction::Buy,
        price_dollars: Decimal::new(35, 2),
        original_quantity: Decimal::from(3),
        filled_quantity: Decimal::ZERO,
        remaining_quantity: Decimal::from(3),
        status: OrderStatus::Resting,
    };
    if order_first {
        state.apply(&event(
            "account",
            vec![SourceRole::KalshiAccount],
            2,
            NormalizedEventKind::OwnOrder(order.clone()),
        ));
    }
    let fill = FillUpdate {
        fill_id: "f1".into(),
        order_id: "o1".into(),
        market_ticker: "M".into(),
        contract_side: ContractSide::Yes,
        action: OrderAction::Buy,
        price_dollars: Decimal::new(35, 2),
        quantity: Decimal::from(3),
        fee_dollars: Decimal::new(-1, 2),
    };
    state.apply(&event(
        "account",
        vec![SourceRole::KalshiAccount],
        3,
        NormalizedEventKind::Fill(fill.clone()),
    ));
    state.apply(&event(
        "account",
        vec![SourceRole::KalshiAccount],
        4,
        NormalizedEventKind::Fill(fill),
    ));
    if !order_first {
        state.apply(&event(
            "account",
            vec![SourceRole::KalshiAccount],
            5,
            NormalizedEventKind::OwnOrder(order.clone()),
        ));
    }
    state.apply(&event(
        "controller",
        vec![SourceRole::KalshiAccount],
        5,
        NormalizedEventKind::CancelRequested(CancelRequested {
            market_ticker: "M".into(),
            order_id: "o1".into(),
        }),
    ));
    let mut filled = order;
    filled.filled_quantity = Decimal::from(3);
    filled.remaining_quantity = Decimal::ZERO;
    filled.status = OrderStatus::Filled;
    state.apply(&event(
        "account",
        vec![SourceRole::KalshiAccount],
        6,
        NormalizedEventKind::OwnOrder(filled),
    ));
    state.apply(&event(
        "reconcile",
        vec![SourceRole::KalshiAccount],
        7,
        NormalizedEventKind::AccountPosition(AccountPosition {
            market_ticker: "M".into(),
            signed_contracts: Decimal::from(3),
            realized_pnl_dollars: Decimal::new(12, 2),
        }),
    ));
    state
}

#[test]
fn source_owned_order_action_and_contract_side_price_feed_locked_cash() {
    let parsed = parse_kalshi_own_order(
        json!({"type":"user_order","sid":22,"msg":{"order_id":"o-no","user_id":"u","ticker":"M","status":"resting","side":"no","action":"buy","is_yes":false,"yes_price_dollars":"0.3500","fill_count_fp":"0.00","remaining_count_fp":"2.00","initial_count_fp":"2.00","taker_fill_cost_dollars":"0.0000","maker_fill_cost_dollars":"0.0000","client_order_id":"c-no","order_group_id":"g","self_trade_prevention_type":"taker_at_cross","created_time":"2026-08-12T18:00:00Z","created_ts_ms":1786557600000_i64,"expiration_time":"2026-08-12T18:15:00Z","expiration_ts_ms":1786558500000_i64,"subaccount_number":0}}),
        "M",
    )
    .unwrap();
    let payload = parsed.payloads.into_iter().next().unwrap();
    assert!(matches!(
        &payload,
        IngestPayload::OwnOrder { action: Some(action), price, .. }
            if action == "buy" && *price == Decimal::new(65, 2)
    ));
    let mut state = BotState::new();
    state.apply(&causal_event(
        "private_orders",
        vec![SourceRole::KalshiAccount],
        1,
        CausalEventType::OwnOrder,
        "M",
        payload,
    ));
    assert_eq!(state.account_truth.locked_cash, Decimal::new(130, 2));
    assert_eq!(
        state.account_truth.orders_by_id["o-no"].action,
        Some(OrderAction::Buy)
    );
}

#[test]
fn source_owned_reconciliation_publishes_authoritative_fee_and_pnl_totals() {
    let mut state = BotState::new();
    state.apply(&causal_event(
        "position_reconciliation",
        vec![SourceRole::KalshiAccount],
        1,
        CausalEventType::Reconciliation,
        "M",
        IngestPayload::Position {
            market_ticker: "M".into(),
            position: Decimal::from(-4),
            realized_pnl_dollars: Some(Decimal::new(125, 2)),
            fees_paid_dollars: Some(Decimal::new(7, 2)),
            position_cost_dollars: Some(Decimal::new(160, 2)),
            reconciliation: true,
        },
    ));
    assert_eq!(state.account_truth.net_directional, Decimal::from(-4));
    assert_eq!(state.account_truth.gross_yes, Decimal::ZERO);
    assert_eq!(state.account_truth.gross_no, Decimal::from(4));
    assert_eq!(
        state.account_truth.realized_pnl_dollars,
        Decimal::new(125, 2)
    );
    assert_eq!(state.account_truth.fees_paid, Decimal::new(7, 2));
    let snapshot = state.account_truth.snapshots.back().unwrap();
    assert_eq!(snapshot.fees_paid, Decimal::new(7, 2));
}

#[test]
fn account_truth_retains_durable_ids_versions_cash_fees_and_reconciles_idempotently() {
    let left = account_sequence(true);
    let right = account_sequence(false);
    for state in [&left, &right] {
        let account = &state.account_truth;
        assert_eq!(account.latest_target_version(), Some(7));
        assert!(account.transition_ids.contains("transition-7"));
        assert_eq!(
            account.order_id_by_client_id.get("c1").map(String::as_str),
            Some("o1")
        );
        assert_eq!(account.orders_by_id["o1"].target_version, Some(7));
        assert_eq!(
            account.orders_by_id["o1"].transition_id.as_deref(),
            Some("transition-7")
        );
        assert_eq!(account.gross_yes, Decimal::from(3));
        assert_eq!(account.gross_no, Decimal::ZERO);
        assert_eq!(account.net_directional, Decimal::from(3));
        assert_eq!(account.locked_cash, Decimal::ZERO);
        assert_eq!(account.fees_paid, Decimal::ZERO);
        assert_eq!(account.rebates_earned, Decimal::new(1, 2));
        assert_eq!(account.fills_by_id.len(), 1);
        assert!(!account.snapshots.is_empty());
        assert!(account
            .snapshots
            .iter()
            .any(|snapshot| snapshot.pending_cancel_ids == vec!["o1"]));
        assert!(account
            .snapshots
            .iter()
            .any(|snapshot| snapshot.locked_cash == Decimal::new(105, 2)));
        assert!(account.pending_cancels.is_empty());
    }
    assert_eq!(left.account_truth.gross_yes, right.account_truth.gross_yes);
    assert_eq!(
        left.account_truth.net_directional,
        right.account_truth.net_directional
    );
    assert_eq!(
        left.account_truth.locked_cash,
        right.account_truth.locked_cash
    );
    assert_eq!(
        left.account_truth.rebates_earned,
        right.account_truth.rebates_earned
    );
}

#[test]
fn unknown_disposition_is_scoped_to_unverified_risk_not_target_or_recovery_actions() {
    let mut state = BotState::new();
    state.apply(&event(
        "market",
        vec![SourceRole::KalshiMarket],
        0,
        NormalizedEventKind::KalshiMarket(market_definition()),
    ));
    state.apply(&event(
        "book",
        vec![SourceRole::KalshiMarket],
        0,
        NormalizedEventKind::KalshiBook(KalshiBookState {
            market_ticker: "M".into(),
            yes_bids: vec![PriceLevel {
                price: Decimal::new(45, 2),
                quantity: Decimal::TEN,
            }],
            yes_asks: vec![PriceLevel {
                price: Decimal::new(55, 2),
                quantity: Decimal::TEN,
            }],
            no_bids: vec![PriceLevel {
                price: Decimal::new(45, 2),
                quantity: Decimal::TEN,
            }],
            no_asks: vec![PriceLevel {
                price: Decimal::new(55, 2),
                quantity: Decimal::TEN,
            }],
            synchronized: true,
            sequence: Some(0),
        }),
    ));
    state.apply(&event(
        "position",
        vec![SourceRole::KalshiAccount],
        1,
        NormalizedEventKind::AccountPosition(AccountPosition {
            market_ticker: "M".into(),
            signed_contracts: Decimal::from(10),
            realized_pnl_dollars: Decimal::ZERO,
        }),
    ));
    state.apply(&event(
        "orders",
        vec![SourceRole::KalshiAccount],
        2,
        NormalizedEventKind::OwnOrder(OwnOrderUpdate {
            order_id: "unknown-buy".into(),
            client_order_id: "client-unknown".into(),
            market_ticker: "M".into(),
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            price_dollars: Decimal::new(40, 2),
            original_quantity: Decimal::from(2),
            filled_quantity: Decimal::ZERO,
            remaining_quantity: Decimal::from(2),
            status: OrderStatus::UnknownDisposition,
        }),
    ));
    state.apply(&event(
        "controller",
        vec![SourceRole::KalshiAccount],
        3,
        NormalizedEventKind::AccountTarget(AccountTargetVersion {
            market_ticker: "M".into(),
            target_version: 9,
            transition_id: "transition-9".into(),
            signed_contracts: Decimal::from(12),
        }),
    ));
    let account = &state.account_truth;
    assert_eq!(account.latest_target_version(), Some(9));
    let mut config = BotConfig::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/example.toml"),
    )
    .unwrap();
    config.operation.kill_file = None;
    assert!(matches!(
        CapabilityGuard::new(&config).evaluate(&state),
        CapabilityDecision::Ready
    ));
    assert!(matches!(
        account.authorize(AccountAction::Cancel),
        ActionAuthorization::Allowed
    ));
    assert!(matches!(
        account.authorize(AccountAction::Reconcile),
        ActionAuthorization::Allowed
    ));
    assert!(matches!(
        account.authorize(AccountAction::Kill),
        ActionAuthorization::Allowed
    ));
    assert!(matches!(
        account.authorize(AccountAction::Place {
            contract_side: ContractSide::Yes,
            action: OrderAction::Buy,
            quantity: Decimal::ONE,
        }),
        ActionAuthorization::Denied(_)
    ));
    assert_eq!(
        account.classify_place(ContractSide::Yes, OrderAction::Buy, Decimal::ONE),
        RiskEffect::RiskIncreasing
    );
    assert_eq!(
        account.authorize(AccountAction::Place {
            contract_side: ContractSide::Yes,
            action: OrderAction::Sell,
            quantity: Decimal::from(2),
        }),
        ActionAuthorization::AllowedVerifiedReduction
    );
    assert_eq!(
        account.classify_place(ContractSide::Yes, OrderAction::Sell, Decimal::from(2)),
        RiskEffect::RiskReducing
    );
}

#[test]
fn controller_snapshots_are_version_and_provenance_coherent_under_concurrency() {
    let store = Arc::new(VersionedStateStore::new());
    store.apply(&event(
        "health",
        Vec::new(),
        1,
        NormalizedEventKind::SourceHealth(SourceHealthEvent {
            source_id: "health".into(),
            state: SourceHealthState::Healthy,
            detail: "initial".into(),
            last_good_sequence: Some(1),
            oldest_queued_age_ms: 0,
        }),
    ));
    let writer = {
        let store = Arc::clone(&store);
        thread::spawn(move || {
            for ns in 2..=2_000 {
                store.apply(&event(
                    "health",
                    Vec::new(),
                    ns,
                    NormalizedEventKind::SourceHealth(SourceHealthEvent {
                        source_id: "health".into(),
                        state: SourceHealthState::Healthy,
                        detail: ns.to_string(),
                        last_good_sequence: Some(ns),
                        oldest_queued_age_ms: 0,
                    }),
                ));
            }
        })
    };
    for _ in 0..2_000 {
        let snapshot = store.snapshot().unwrap();
        assert_eq!(snapshot.state_version, snapshot.provenance.state_version);
        assert_eq!(snapshot.state.state_version, snapshot.state_version);
        assert_eq!(
            snapshot.state.clock.last_event_monotonic_ns,
            snapshot.provenance.monotonic_ns
        );
        assert_eq!(snapshot.state.provenance.back(), Some(&snapshot.provenance));
    }
    writer.join().unwrap();
    let final_snapshot = store.snapshot().unwrap();
    assert_eq!(final_snapshot.state.clock.last_event_monotonic_ns, 2_000);

    // Holding an immutable controller view for evaluation does not retain the
    // store lock: new ingress can publish a later version concurrently.
    let held_for_evaluation = store.snapshot().unwrap();
    let prior_version = held_for_evaluation.state_version;
    let writer_store = Arc::clone(&store);
    thread::spawn(move || {
        writer_store.apply(&event(
            "health",
            Vec::new(),
            2_001,
            NormalizedEventKind::SourceHealth(SourceHealthEvent {
                source_id: "health".into(),
                state: SourceHealthState::Healthy,
                detail: "new while prior snapshot is evaluated".into(),
                last_good_sequence: Some(2_001),
                oldest_queued_age_ms: 0,
            }),
        ));
    })
    .join()
    .unwrap();
    assert_eq!(held_for_evaluation.state_version, prior_version);
    assert!(store.snapshot().unwrap().state_version > prior_version);
}

fn market_definition() -> KalshiMarketDefinition {
    KalshiMarketDefinition {
        series_ticker: "KXHYPE15M".into(),
        event_ticker: "E".into(),
        market_ticker: "M".into(),
        yes_predicate_hash: "predicate".into(),
        open_time: Utc.timestamp_millis_opt(1_710_000_000_000).unwrap(),
        close_time: Utc.timestamp_millis_opt(1_710_000_900_000).unwrap(),
        settlement_source_text: "official HYPEUSD_RTI final-minute average".into(),
        benchmark_product_id: "HYPEUSD_RTI".into(),
        strike: Decimal::from(42),
        price_increment: Decimal::new(1, 2),
        quantity_increment: Decimal::ONE,
        rule_hash: "rule-hash".into(),
        tradable: true,
    }
}

fn replay_phase0_cycle(starting_side: ContractSide) -> BotState {
    let trace = build_reference_cycle(starting_side);
    let mut state = BotState::new();
    let mut ns = 1;
    state.apply(&event(
        "market",
        vec![SourceRole::KalshiMarket],
        ns,
        NormalizedEventKind::KalshiMarket(market_definition()),
    ));
    ns += 1;
    state.apply(&event(
        "book",
        vec![SourceRole::KalshiMarket],
        ns,
        NormalizedEventKind::KalshiBook(KalshiBookState {
            market_ticker: "M".into(),
            yes_bids: vec![PriceLevel {
                price: Decimal::new(45, 2),
                quantity: Decimal::TEN,
            }],
            yes_asks: vec![PriceLevel {
                price: Decimal::new(55, 2),
                quantity: Decimal::TEN,
            }],
            no_bids: vec![PriceLevel {
                price: Decimal::new(45, 2),
                quantity: Decimal::TEN,
            }],
            no_asks: vec![PriceLevel {
                price: Decimal::new(55, 2),
                quantity: Decimal::TEN,
            }],
            synchronized: true,
            sequence: Some(ns),
        }),
    ));
    ns += 1;
    state.apply(&event(
        "benchmark",
        vec![SourceRole::OfficialBenchmark],
        ns,
        NormalizedEventKind::Benchmark(BenchmarkObservation {
            product_id: "HYPEUSD_RTI".into(),
            value: Decimal::from(42),
            upstream_timestamp: None,
            sequence: Some(ns),
            running_average: None,
            running_count: None,
        }),
    ));
    let mut signed = Decimal::ZERO;
    for step in trace.steps {
        match step {
            ReferenceCycleStep::Target(target) => {
                ns += 1;
                state.apply(&event(
                    "controller",
                    vec![SourceRole::KalshiAccount],
                    ns,
                    NormalizedEventKind::AccountTarget(AccountTargetVersion {
                        market_ticker: "M".into(),
                        target_version: target.version,
                        transition_id: format!("transition-{}", target.version),
                        signed_contracts: target.signed_contracts,
                    }),
                ));
            }
            ReferenceCycleStep::Order(order) => {
                ns += 1;
                state.apply(&event(
                    "orders",
                    vec![SourceRole::KalshiAccount],
                    ns,
                    NormalizedEventKind::OwnOrder(OwnOrderUpdate {
                        order_id: format!("order-{}", order.client_order_id),
                        client_order_id: order.client_order_id,
                        market_ticker: "M".into(),
                        contract_side: order.side,
                        action: order.action,
                        price_dollars: order.price_dollars,
                        original_quantity: order.quantity,
                        filled_quantity: Decimal::ZERO,
                        remaining_quantity: order.quantity,
                        status: OrderStatus::Resting,
                    }),
                ));
            }
            ReferenceCycleStep::Fill(fill) => {
                ns += 1;
                let order_id = format!("order-{}", fill.client_order_id);
                state.apply(&event(
                    "fills",
                    vec![SourceRole::KalshiAccount],
                    ns,
                    NormalizedEventKind::Fill(FillUpdate {
                        fill_id: fill.fill_id,
                        order_id: order_id.clone(),
                        market_ticker: "M".into(),
                        contract_side: fill.side,
                        action: fill.action,
                        price_dollars: fill.price_dollars,
                        quantity: fill.quantity,
                        fee_dollars: fill.fee_dollars,
                    }),
                ));
                signed += match (fill.side, fill.action) {
                    (ContractSide::Yes, OrderAction::Buy)
                    | (ContractSide::No, OrderAction::Sell) => fill.quantity,
                    (ContractSide::Yes, OrderAction::Sell)
                    | (ContractSide::No, OrderAction::Buy) => -fill.quantity,
                };
                ns += 1;
                state.apply(&event(
                    "positions",
                    vec![SourceRole::KalshiAccount],
                    ns,
                    NormalizedEventKind::AccountPosition(AccountPosition {
                        market_ticker: "M".into(),
                        signed_contracts: signed,
                        realized_pnl_dollars: Decimal::ZERO,
                    }),
                ));
                let prior = state.account_truth.orders_by_id[&order_id].clone();
                ns += 1;
                state.apply(&event(
                    "orders",
                    vec![SourceRole::KalshiAccount],
                    ns,
                    NormalizedEventKind::OwnOrder(OwnOrderUpdate {
                        order_id,
                        client_order_id: prior.client_order_id,
                        market_ticker: "M".into(),
                        contract_side: prior.contract_side,
                        action: prior.action.unwrap(),
                        price_dollars: prior.price_dollars,
                        original_quantity: prior.original_quantity,
                        filled_quantity: prior.original_quantity,
                        remaining_quantity: Decimal::ZERO,
                        status: OrderStatus::Filled,
                    }),
                ));
            }
            _ => {}
        }
    }
    state
}

#[test]
fn phase0_yes_and_no_cycles_replay_through_real_normalized_reducers() {
    for starting_side in [ContractSide::Yes, ContractSide::No] {
        let state = replay_phase0_cycle(starting_side);
        assert_eq!(state.contract_generation.generation, 1);
        assert_eq!(state.current_market_ticker(), Some("M"));
        assert!(state.kalshi_executable.synchronized);
        assert_eq!(state.official_benchmark_level(), Some(Decimal::from(42)));
        assert_eq!(state.account_truth.target_versions.len(), 2);
        assert_eq!(state.account_truth.latest_target_version(), Some(2));
        assert_eq!(state.account_truth.orders_by_id.len(), 3);
        assert_eq!(state.account_truth.fills_by_id.len(), 3);
        assert_eq!(state.account_truth.fees_paid, Decimal::new(3, 2));
        assert_eq!(state.account_truth.locked_cash, Decimal::ZERO);
        assert_eq!(
            state.account_truth.net_directional.signum(),
            starting_side.opposite().sign()
        );
        assert_eq!(
            state.account_truth.gross_yes - state.account_truth.gross_no,
            state.account_truth.net_directional
        );
    }
}

fn replay_targets_with_optional_context(
    targets: Vec<kalshi_hype_dual_momentum_bot::intent_contract::TargetDirective>,
) -> BotState {
    let mut state = BotState::new();
    state.apply(&event(
        "market",
        vec![SourceRole::KalshiMarket],
        1,
        NormalizedEventKind::KalshiMarket(market_definition()),
    ));
    for (index, target) in targets.into_iter().enumerate() {
        let ns = 2 + index as u64 * 2;
        state.apply(&event(
            "controller",
            vec![SourceRole::KalshiAccount],
            ns,
            NormalizedEventKind::AccountTarget(AccountTargetVersion {
                market_ticker: "M".into(),
                target_version: target.version,
                transition_id: format!("transition-{}", target.version),
                signed_contracts: target.signed_contracts,
            }),
        ));
        state.apply(&causal_event(
            "optional_probability",
            vec![SourceRole::IndependentProbability],
            ns + 1,
            CausalEventType::Ticker,
            "OPTIONAL",
            IngestPayload::Ticker {
                instrument: "OPTIONAL".into(),
                bid: Decimal::new(1 + index as i64, 2),
                ask: Decimal::new(99 - index as i64, 2),
                last: Decimal::new(50, 2),
            },
        ));
        assert_eq!(
            state.account_truth.latest_target_version(),
            Some(target.version)
        );
    }
    state
}

#[test]
fn phase0_multiflip_failed_turns_and_optional_context_replay_without_sign_veto() {
    let multi = build_multi_flip_trace();
    let state = replay_targets_with_optional_context(multi.targets.clone());
    assert_eq!(state.account_truth.target_versions.len(), 6);
    assert_eq!(state.account_truth.latest_target_version(), Some(6));
    assert_eq!(
        state.account_truth.target_versions[&6]
            .signed_contracts
            .signum(),
        LegDirection::Yes.signed(Decimal::ONE).signum()
    );

    for (prior, label) in [
        (LegDirection::Yes, ResumedContinuationLabel::ResumedDown),
        (LegDirection::No, ResumedContinuationLabel::ResumedUp),
    ] {
        let mut contract = IntentContract::new(format!("failed-{prior:?}"));
        let initial = contract
            .initialize(prior, Decimal::ONE, Decimal::new(5, 1))
            .unwrap();
        let attempted = contract
            .begin_reversal_attempt(prior.opposite(), Decimal::ONE, Decimal::new(8, 1))
            .unwrap();
        let recovered = contract
            .resumed_continuation(prior, label, Decimal::ONE, Decimal::ONE)
            .unwrap();
        let state =
            replay_targets_with_optional_context(vec![initial, attempted, recovered.clone()]);
        assert_eq!(
            state.account_truth.latest_target_version(),
            Some(recovered.version)
        );
        assert_eq!(
            state.account_truth.target_versions[&recovered.version]
                .signed_contracts
                .signum(),
            prior.signed(Decimal::ONE).signum()
        );
    }

    let mut nested = IntentContract::new("generation-nested");
    let parent = nested
        .initialize(LegDirection::Yes, Decimal::ONE, Decimal::new(5, 1))
        .unwrap();
    let child = nested
        .begin_reversal_attempt(LegDirection::No, Decimal::ONE, Decimal::new(6, 1))
        .unwrap();
    nested.confirm_reversal().unwrap();
    let reentry = nested
        .return_to_parent(Decimal::ONE, Decimal::new(8, 1))
        .unwrap();
    let state = replay_targets_with_optional_context(vec![parent, child, reentry.clone()]);
    assert_eq!(
        state.account_truth.latest_target_version(),
        Some(reentry.version)
    );
    assert!(state.account_truth.target_versions[&reentry.version].signed_contracts > Decimal::ZERO);

    let mut contextual = IntentContract::new("generation-context");
    let mut targets = vec![contextual
        .initialize(LegDirection::No, Decimal::ONE, Decimal::new(5, 1))
        .unwrap()];
    for (index, kind) in [
        ContextEvidenceKind::FairValue,
        ContextEvidenceKind::SettlementProbability,
        ContextEvidenceKind::SourceLead,
        ContextEvidenceKind::OptionalSourceAbsent,
        ContextEvidenceKind::SpecialistOutput,
        ContextEvidenceKind::ModelPromotion,
        ContextEvidenceKind::SpreadDepthFees,
    ]
    .into_iter()
    .enumerate()
    {
        targets.push(
            contextual
                .apply_context(
                    kind,
                    Decimal::new((index + 1) as i64, 1),
                    Decimal::new(4, 1),
                )
                .unwrap(),
        );
    }
    let state = replay_targets_with_optional_context(targets);
    assert!(state
        .account_truth
        .target_versions
        .values()
        .all(|target| target.signed_contracts < Decimal::ZERO));
}

#[test]
fn clock_and_source_health_are_named_state_not_market_aliases() {
    let mut state = BotState::new();
    state.apply(&event(
        "health",
        Vec::new(),
        1,
        NormalizedEventKind::SourceHealth(SourceHealthEvent {
            source_id: "coinbase".into(),
            state: SourceHealthState::Healthy,
            detail: "ok".into(),
            last_good_sequence: Some(1),
            oldest_queued_age_ms: 0,
        }),
    ));
    state.apply(&event(
        "slower_regime",
        vec![SourceRole::Context],
        2,
        NormalizedEventKind::NativeMetric(NativeMetric {
            namespace: "regime".into(),
            name: "volatility".into(),
            value: Decimal::new(25, 2),
            unit: "normalized".into(),
            dimensions: Default::default(),
        }),
    ));
    state.apply(&event(
        "clock",
        Vec::new(),
        3,
        NormalizedEventKind::Timer(TimerEvent {
            market_ticker: Some("M".into()),
            seconds_remaining: Some(Decimal::from(90)),
            final_minute: false,
        }),
    ));
    assert!(state.source_is_usable("coinbase"));
    assert_eq!(state.clock.seconds_remaining, Some(Decimal::from(90)));
    assert_eq!(
        state.slower_regime.metrics["regime:volatility"].value,
        Decimal::new(25, 2)
    );
    assert!(state.constituents.is_empty());
}
