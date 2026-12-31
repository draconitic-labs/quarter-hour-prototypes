use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use kalshi_hype_dual_momentum_bot::{
    causal_event::{
        CausalEnvelope, CausalEnvelopeError, CausalEventType, Continuity, ContinuityState,
        Provenance, SequenceTracker,
    },
    clock::CausalClock,
    config::{
        ContinuityContract, GapPolicy, QueueConfig, SourceConfig, TransportConfig,
    },
    domain::{
        ContinuityState as DomainContinuityState, EventMetadata, EventPriority, NormalizedEvent,
        NormalizedEventKind, SourceHealthEvent, SourceHealthState, SourceRole,
    },
    event_bus::EventBus,
    ingest::{
        health::{HealthClass, SourceHealth},
        journal::{JournalClass, JournalError, NonBlockingJournal},
        lanes::{Lane, LaneClass, LaneError, SegregatedIngress},
        providers::{
            parse_bitstamp, parse_cf_benchmark, parse_coinbase, parse_hyperliquid,
            parse_hyperliquid_metadata,
            parse_kalshi_book, parse_kalshi_fill, parse_kalshi_market, parse_kalshi_own_order,
            parse_kalshi_position, parse_kalshi_ticker, parse_kalshi_trade, parse_kraken,
        },
        replay::{
            deterministic_recovery_replay, BenchmarkReduceOutcome, BenchmarkReducerState,
            ReplayStimulus,
        },
        scheduler::{DecisionCause, DecisionScheduler},
        runtime::IdentityBinding,
        IngestPayload, QuantitySemantics,
    },
    source_manifest::required_phase2_manifests,
    streams::{ConfigDrivenAdapter, LaneCommand, LaneSupervisor, SourceAdapter},
};
use rust_decimal::Decimal;
use uuid::Uuid;
use serde_json::json;

#[test]
fn causal_envelope_round_trips_and_rejects_future_parent_availability() {
    let envelope = CausalEnvelope {
        event_id: "e1".into(),
        source_id: "kalshi".into(),
        instrument: "KXHYPE15M-X".into(),
        connection_generation: 3,
        provider_time: Some(Utc.timestamp_millis_opt(1_710_000_000_123).unwrap()),
        exchange_time: None,
        local_receive_wall: Utc.timestamp_millis_opt(1_710_000_000_130).unwrap(),
        local_receive_monotonic_ns: 1_100,
        sequence: Some(42),
        update_id: Some("u42".into()),
        parser_version: "phase2-v1".into(),
        schema_version: 1,
        event_type: CausalEventType::Benchmark,
        continuity: Continuity {
            state: ContinuityState::Continuous,
            expected_next_sequence: Some(43),
            observed_sequence: Some(42),
            skipped_versions: 0,
        },
        provenance: Provenance {
            raw_frame_sha256: "abc".into(),
            parent_event_ids: vec!["parent".into()],
            parent_available_monotonic_ns: vec![1_000],
            derived_compute_ns: 100,
        },
        payload: "value".to_owned(),
    };
    assert_eq!(
        serde_json::from_str::<CausalEnvelope<String>>(&serde_json::to_string(&envelope).unwrap())
            .unwrap(),
        envelope
    );
    assert_eq!(envelope.validate_causal_availability(), Ok(()));
    let mut invalid = envelope;
    invalid.local_receive_monotonic_ns = 1_099;
    assert_eq!(
        invalid.validate_causal_availability(),
        Err(CausalEnvelopeError::BeforeParentsAvailable)
    );
}

#[test]
fn sequence_gap_stays_invalid_until_snapshot_recovery() {
    let mut tracker = SequenceTracker::default();
    assert_eq!(
        tracker.update(10).state,
        ContinuityState::InvalidUntilSnapshot
    );
    assert_eq!(tracker.snapshot(10).state, ContinuityState::Continuous);
    assert_eq!(tracker.update(11).state, ContinuityState::Continuous);
    assert_eq!(tracker.update(11).state, ContinuityState::Duplicate);
    assert_eq!(tracker.update(14).state, ContinuityState::Gap);
    assert_eq!(tracker.update(15).state, ContinuityState::Gap);
    assert_eq!(tracker.snapshot(20).state, ContinuityState::Continuous);
    assert_eq!(tracker.update(21).state, ContinuityState::Continuous);
}

#[test]
fn runtime_ingress_ownership_is_not_centralized() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let app = std::fs::read_to_string(root.join("src/app.rs")).unwrap();
    let adapter = std::fs::read_to_string(root.join("src/streams/config_driven.rs")).unwrap();
    let bus = std::fs::read_to_string(root.join("src/event_bus.rs")).unwrap();
    assert!(!app.contains("NormalizerRegistry"));
    assert!(!app.contains(".normalize("));
    assert!(adapter.contains("SourceOwnedIngress"));
    assert!(adapter.contains("self.ingress.parse"));
    assert!(bus.contains("mpsc::Sender<NormalizedEvent>"));
    assert!(!bus.contains("Sender<RawSourceEvent>"));
}

#[test]
fn kalshi_public_fixed_point_schemas_are_explicit_and_strict() {
    let market = parse_kalshi_market(json!({"type":"market_discovery","seq":1,"msg":{"series_ticker":"KXHYPE15M","event_ticker":"E","market_ticker":"M","rule_text":"rule","open_time":"2026-08-12T18:00:00Z","close_time":"2026-08-12T18:15:00Z"}}), "KXHYPE15M").unwrap();
    assert!(matches!(
        market.payloads[0],
        IngestPayload::MarketDiscovery { .. }
    ));
    parse_kalshi_market(
        json!({"type":"market_lifecycle_v2","seq":2,"msg":{"series_ticker":"KXHYPE15M","event_ticker":"E","market_ticker":"M","rule_text":"rule","open_time":"2026-08-12T18:00:00Z","close_time":"2026-08-12T18:15:00Z","state":"open"}}),
        "M",
    )
    .unwrap();
    assert!(parse_kalshi_market(
        json!({"type":"market_lifecycle_v2","seq":2,"msg":{"series_ticker":"KXHYPE15M","event_ticker":"E","market_ticker":"WRONG","rule_text":"rule","open_time":"2026-08-12T18:00:00Z","close_time":"2026-08-12T18:15:00Z","state":"open"}}),
        "M",
    )
    .is_err());
    let snapshot = parse_kalshi_book(json!({"type":"orderbook_snapshot","sid":2,"seq":2,"msg":{"market_ticker":"M","market_id":"id","yes_dollars_fp":[["0.3200","10.00"]],"no_dollars_fp":[["0.6000","4.00"]]}}), "M").unwrap();
    assert_eq!(snapshot.sequence, Some(2));
    let delta = parse_kalshi_book(json!({"type":"orderbook_delta","sid":2,"seq":3,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.3300","delta_fp":"-2.00","side":"yes","ts":"2026-08-12T18:01:00Z","ts_ms":1786557660000_i64}}), "M").unwrap();
    assert!(matches!(
        delta.payloads[0],
        IngestPayload::BookDelta {
            semantics: QuantitySemantics::Delta,
            ..
        }
    ));
    parse_kalshi_ticker(json!({"type":"ticker","sid":11,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.480","yes_bid_dollars":"0.450","yes_ask_dollars":"0.530","volume_fp":"10.00","open_interest_fp":"2.00","dollar_volume":5,"dollar_open_interest":1,"yes_bid_size_fp":"3.00","yes_ask_size_fp":"4.00","last_trade_size_fp":"1.00","ts":1786557660,"ts_ms":1786557660000_i64,"time":"2026-08-12T18:01:00Z"}}), "M").unwrap();
    parse_kalshi_trade(json!({"type":"trade","sid":11,"msg":{"trade_id":"t1","market_ticker":"M","yes_price_dollars":"0.360","no_price_dollars":"0.640","count_fp":"136.00","taker_side":"no","is_block_trade":false,"ts":1786557660,"ts_ms":1786557660000_i64}}), "M").unwrap();
    assert!(parse_kalshi_trade(json!({"type":"trade","sid":11,"msg":{"trade_id":"t1","market_ticker":"WRONG","yes_price_dollars":"0.360","no_price_dollars":"0.640","count_fp":"1.00","taker_side":"no","is_block_trade":false,"ts":1,"ts_ms":1}}), "M").is_err());
    assert!(parse_kalshi_book(json!({"type":"orderbook_snapshot","sid":2,"seq":2,"msg":{"market_ticker":"M","market_id":"id","yes_dollars_fp":[],"no_dollars_fp":[],"unsupported":true}}), "M").is_err());
}

#[test]
fn kalshi_private_events_cover_orders_fills_positions_and_reconciliation() {
    let order = json!({"type":"user_order","sid":22,"msg":{"order_id":"o1","user_id":"u","ticker":"M","status":"resting","side":"yes","is_yes":true,"yes_price_dollars":"0.3500","fill_count_fp":"2.00","remaining_count_fp":"8.00","initial_count_fp":"10.00","taker_fill_cost_dollars":"0.0000","maker_fill_cost_dollars":"0.0000","client_order_id":"c1","order_group_id":"g","self_trade_prevention_type":"taker_at_cross","created_time":"2026-08-12T18:00:00Z","created_ts_ms":1786557600000_i64,"expiration_time":"2026-08-12T18:15:00Z","expiration_ts_ms":1786558500000_i64,"subaccount_number":0}});
    let parsed = parse_kalshi_own_order(order, "M").unwrap();
    assert!(
        matches!(parsed.payloads[0], IngestPayload::OwnOrder { ref status, .. } if status == "resting")
    );
    let fill = json!({"type":"fill","sid":13,"msg":{"trade_id":"f1","order_id":"o1","market_ticker":"M","is_taker":true,"side":"yes","yes_price_dollars":"0.750","count_fp":"2.00","action":"buy","ts":1786557660,"ts_ms":1786557660000_i64,"post_position_fp":"2.00","purchased_side":"yes","subaccount":0}});
    parse_kalshi_fill(fill.clone(), "M").unwrap();
    parse_kalshi_fill(fill, "M").unwrap();
    let position = json!({"type":"market_position","sid":14,"msg":{"user_id":"u","market_ticker":"M","position_fp":"2.00","position_cost_dollars":"0.70","realized_pnl_dollars":"0.12","fees_paid_dollars":"0.03"}});
    let stream = parse_kalshi_position(position.clone(), "M", false).unwrap();
    let reconcile = parse_kalshi_position(position, "M", true).unwrap();
    assert!(matches!(
        stream.payloads[0],
        IngestPayload::Position {
            reconciliation: false,
            fees_paid_dollars: Some(fees),
            ..
        } if fees == Decimal::new(3, 2)
    ));
    assert!(matches!(
        reconcile.payloads[0],
        IngestPayload::Position {
            reconciliation: true,
            ..
        }
    ));

    for status in [
        "acknowledged",
        "partially_filled",
        "canceled",
        "replaced",
        "executed",
        "rejected",
        "expired",
        "unknown_disposition",
    ] {
        let mut fixture = json!({"type":"user_order","sid":22,"msg":{"order_id":"o1","user_id":"u","ticker":"M","status":status,"side":"yes","is_yes":true,"yes_price_dollars":"0.3500","fill_count_fp":"2.00","remaining_count_fp":"8.00","initial_count_fp":"10.00","taker_fill_cost_dollars":"0.0000","maker_fill_cost_dollars":"0.0000","client_order_id":"c1","order_group_id":"g","self_trade_prevention_type":"taker_at_cross","created_time":"2026-08-12T18:00:00Z","created_ts_ms":1786557600000_i64,"expiration_time":"2026-08-12T18:15:00Z","expiration_ts_ms":1786558500000_i64,"subaccount_number":0}});
        fixture["msg"]["status"] = json!(status);
        parse_kalshi_own_order(fixture, "M").unwrap();
    }
}

#[test]
fn benchmark_keeps_upstream_time_trailing_and_final_window_distinct() {
    let parsed = parse_cf_benchmark(json!({"type":"cfbenchmarks_value","sid":1,"seq":42,"msg":{"index_id":"HYPEUSD_RTI","received_at":1710000000130_i64,"data":"{\"type\":\"value\",\"id\":\"HYPEUSD_RTI\",\"time\":1710000000123,\"value\":\"42.12\"}","avg_60s_data":{"value":"42.10","window_size":3,"window_start_ts_ms":1709999940123_i64,"window_end_ts_exclusive":1710000000123_i64},"last_60s_windowed_average_15min":{"value":"42.11","window_size":14,"window_start_ts_ms":1709999980000_i64,"window_end_ts_exclusive":1710000000123_i64}}}), "HYPEUSD_RTI").unwrap();
    assert_eq!(parsed.sequence, Some(42));
    assert_eq!(parsed.update_id.as_deref(), Some("1710000000123"));
    assert_eq!(
        parsed.exchange_time,
        Some(Utc.timestamp_millis_opt(1_710_000_000_130).unwrap())
    );
    assert!(matches!(
        parsed.payloads[0],
        IngestPayload::Benchmark {
            trailing_count: 3,
            final_minute_count: Some(14),
            ..
        }
    ));
}

#[test]
fn hyperliquid_spot_perp_and_context_preserve_metadata_identity() {
    parse_hyperliquid(json!({"channel":"l2Book","data":{"coin":"@107","levels":[[{"px":"42.0","sz":"3","n":1}],[{"px":"42.1","sz":"4","n":1}]],"time":1710000000123_i64}}), "@107").unwrap();
    parse_hyperliquid(json!({"channel":"trades","data":[{"coin":"HYPE","side":"B","px":"42.0","sz":"2","hash":"h","time":1710000000123_i64,"tid":7,"users":["a","b"]}]}), "HYPE").unwrap();
    let ctx = parse_hyperliquid(json!({"channel":"activeAssetCtx","data":{"coin":"HYPE","ctx":{"markPx":"42.0","oraclePx":"41.9","funding":"0.0001","openInterest":"1000","premium":"0.1"}}}), "HYPE").unwrap();
    assert!(matches!(
        ctx.payloads[0],
        IngestPayload::NativeContext {
            oracle: Some(_),
            ..
        }
    ));
    assert!(parse_hyperliquid(
        json!({"channel":"l2Book","data":{"coin":"HYPE","levels":[[],[]],"time":1}}),
        "@107"
    )
    .is_err());
}

#[tokio::test]
async fn hyperliquid_metadata_remap_and_reconnect_keep_spot_identity_exact() {
    let metadata = |market_name: &str, market_index: u64| {
        json!({
            "tokens": [
                {"name":"USDC","szDecimals":8,"weiDecimals":8,"index":0,"tokenId":"0x00","isCanonical":true,"evmContract":null,"fullName":null},
                {"name":"HYPE","szDecimals":2,"weiDecimals":8,"index":150,"tokenId":"0x96","isCanonical":true,"evmContract":null,"fullName":"Hyperliquid"}
            ],
            "universe": [
                {"name":market_name,"tokens":[150,0],"index":market_index,"isCanonical":true}
            ]
        })
    };
    let first_mapping = parse_hyperliquid_metadata(metadata("@107", 107), "HYPE").unwrap();
    assert!(matches!(
        &first_mapping.payloads[0],
        IngestPayload::InstrumentMapping {
            market_kind,
            instrument,
            asset_index: 107,
            ..
        } if market_kind == "spot" && instrument == "@107"
    ));
    let perp_mapping = parse_hyperliquid_metadata(
        json!({"universe":[{"name":"BTC","szDecimals":5,"maxLeverage":50},{"name":"HYPE","szDecimals":2,"maxLeverage":3}],"marginTables":[]}),
        "HYPE",
    )
    .unwrap();
    assert!(matches!(
        &perp_mapping.payloads[0],
        IngestPayload::InstrumentMapping {
            market_kind,
            instrument,
            asset_index: 1,
            ..
        } if market_kind == "perpetual" && instrument == "HYPE"
    ));

    let identity = IdentityBinding::bound("@107");
    let source = Arc::new(SourceConfig {
        id: "hyperliquid_hype_spot_fixture".into(),
        enabled: true,
        transport: TransportConfig::DisabledPlaceholder {
            reason: "offline fixture".into(),
        },
        priority: EventPriority::Critical,
        roles: vec![SourceRole::PriceDiscoveryLeader],
        queue: QueueConfig {
            max_events: 8,
            max_causal_age_ms: 1_000,
            warn_fraction: Decimal::new(75, 2),
            coalesce_latest: false,
        },
        normalization_profile: "hyperliquid_market".into(),
        continuity: ContinuityContract {
            sequence_field: None,
            source_timestamp_field: Some("data.time".into()),
            exchange_timestamp_field: None,
            checksum_field: None,
            snapshot_recovery_supported: true,
            snapshot_url: Some("offline://l2Book".into()),
            gap_policy: GapPolicy::FetchSnapshotThenResume,
        },
        headers_from_environment: Vec::new(),
    });
    let mut bus = EventBus::new(8);
    let publisher = bus.make_lane(
        source.id.clone(),
        source.priority,
        false,
        source.queue.clone(),
    );
    let mut adapter = ConfigDrivenAdapter::new(source, CausalClock::default(), identity.clone())
        .unwrap();
    adapter
        .ingest_frame(
            json!({"channel":"l2Book","data":{"coin":"@107","levels":[[],[]],"time":1710000000123_i64}}),
            &publisher,
        )
        .unwrap();
    let first = bus.recv().await.unwrap();
    assert!(matches!(
        first.kind,
        NormalizedEventKind::CausalIngress(CausalEnvelope {
            connection_generation: 1,
            instrument,
            ..
        }) if instrument == "@107"
    ));

    adapter.recover(&publisher).await.unwrap();
    let remapped = parse_hyperliquid_metadata(metadata("@108", 108), "HYPE").unwrap();
    let IngestPayload::InstrumentMapping { instrument, .. } = &remapped.payloads[0] else {
        panic!("metadata did not produce a mapping")
    };
    identity.bind_exact(instrument.clone()).unwrap();
    assert!(adapter
        .ingest_frame(
            json!({"channel":"l2Book","data":{"coin":"@107","levels":[[],[]],"time":1710000001123_i64}}),
            &publisher,
        )
        .is_err());
    adapter
        .ingest_frame(
            json!({"channel":"l2Book","data":{"coin":"@108","levels":[[],[]],"time":1710000002123_i64}}),
            &publisher,
        )
        .unwrap();
    let second = bus.recv().await.unwrap();
    assert!(matches!(
        second.kind,
        NormalizedEventKind::CausalIngress(CausalEnvelope {
            connection_generation: 2,
            instrument,
            ..
        }) if instrument == "@108"
    ));
}

#[test]
fn each_constituent_has_explicit_snapshot_update_or_recovery_identity() {
    parse_coinbase(
        json!({"type":"snapshot","product_id":"HYPE-USD","bids":[["42","1"]],"asks":[["43","2"]]}),
        "HYPE-USD",
    )
    .unwrap();
    let update = parse_coinbase(json!({"type":"l2update","product_id":"HYPE-USD","time":"2026-08-12T18:00:00Z","changes":[["buy","42","0"]]}), "HYPE-USD").unwrap();
    assert!(matches!(
        update.payloads[0],
        IngestPayload::BookDelta {
            semantics: QuantitySemantics::Replace,
            ..
        }
    ));
    let bitstamp = json!({"instrument":"HYPE/USD","timestamp":"2026-08-12T18:00:00Z","update_id":"100","bids":[{"price":"42","quantity":"1"}],"asks":[{"price":"43","quantity":"1"}]});
    parse_bitstamp(bitstamp, "HYPE/USD").unwrap();
    let kraken = json!({"instrument":"HYPE/USD","timestamp":"2026-08-12T18:00:00Z","sequence":11,"checksum":"abc","bids":[{"price":"42","quantity":"1"}],"asks":[{"price":"43","quantity":"1"}]});
    parse_kraken(kraken, "HYPE/USD").unwrap();
}

#[test]
fn health_states_are_distinct_and_causal() {
    let base = SourceHealth {
        causal_age_ms: 0,
        upstream_age_ms: Some(0),
        connected: true,
        continuity_severity: 0,
        consistency: Some(1.0),
        recovery_stability: 1.0,
        backlog_events: 0,
        backlog_age_ms: 0,
        skipped_versions: 0,
        recovering: false,
    };
    assert_eq!(base.classify(100, 500), HealthClass::Healthy);
    let mut state = base.clone();
    state.causal_age_ms = 100;
    assert_eq!(state.classify(100, 500), HealthClass::Quiet);
    state = base.clone();
    state.connected = false;
    assert_eq!(state.classify(100, 500), HealthClass::Disconnected);
    state = base.clone();
    state.upstream_age_ms = Some(500);
    assert_eq!(state.classify(100, 500), HealthClass::StaleUpstream);
    state = base.clone();
    state.backlog_events = 1;
    state.backlog_age_ms = 500;
    assert_eq!(state.classify(100, 500), HealthClass::LocalBacklog);
    state = base;
    state.recovering = true;
    assert_eq!(state.classify(100, 500), HealthClass::Recovering);
}

#[test]
fn ordered_and_account_lanes_never_coalesce_while_latest_value_is_versioned() {
    let mut ordered = Lane::ordered(LaneClass::OrderedMarket, 2);
    ordered.publish(1).unwrap();
    ordered.publish(2).unwrap();
    assert_eq!(ordered.publish(3), Err(LaneError::CapacityExceeded));
    assert_eq!(ordered.pop().unwrap().value, 1);
    assert_eq!(ordered.pop().unwrap().value, 2);
    let mut latest = Lane::replaceable();
    latest.publish(1).unwrap();
    latest.publish(2).unwrap();
    let value = latest.pop().unwrap();
    assert_eq!(value.value, 2);
    assert_eq!(value.version, 2);
    assert_eq!(value.skipped_versions, 1);
    let mut ingress = SegregatedIngress::new(2, 1);
    ingress.market.publish("market").unwrap();
    assert_eq!(
        ingress.market.publish("burst"),
        Err(LaneError::CapacityExceeded)
    );
    ingress.account.publish("fill").unwrap();
    ingress.account.publish("position").unwrap();
    assert_eq!(ingress.account.len(), 2);
}

#[test]
fn journal_pressure_is_nonblocking_visible_and_execution_protected() {
    let mut journal = NonBlockingJournal::new(1, 1);
    journal.handoff(JournalClass::Raw, "raw1", 10).unwrap();
    assert_eq!(
        journal.handoff(JournalClass::Raw, "raw2", 11),
        Err(JournalError::RawIncomplete)
    );
    assert_eq!(journal.incomplete_intervals.len(), 1);
    journal
        .handoff(JournalClass::DerivedReplaceable, "d1", 12)
        .unwrap();
    journal
        .handoff(JournalClass::DerivedReplaceable, "d2", 13)
        .unwrap();
    assert_eq!(journal.derived_latest, Some("d2"));
    journal
        .handoff(JournalClass::ExecutionProtected, "fill", 14)
        .unwrap();
    assert_eq!(
        journal.handoff(JournalClass::ExecutionProtected, "order", 15),
        Err(JournalError::ExecutionCapacityExceeded)
    );
    assert_eq!(journal.execution.front(), Some(&"fill"));
    journal.recover_raw(20);
    assert_eq!(journal.incomplete_intervals[0].end_monotonic_ns, Some(20));
}

#[test]
fn material_events_precede_heartbeat_without_reordering_events() {
    let mut scheduler = DecisionScheduler::new(5, 100);
    scheduler.material_event(10);
    scheduler.material_event(12);
    assert_eq!(scheduler.due(14), None);
    assert_eq!(scheduler.due(15), Some(DecisionCause::MaterialEvent));
    scheduler.decided(15);
    assert_eq!(scheduler.due(114), None);
    assert_eq!(scheduler.due(115), Some(DecisionCause::Heartbeat));
}

#[test]
fn every_required_source_manifest_is_offline_complete() {
    let manifests = required_phase2_manifests();
    assert_eq!(manifests.len(), 8);
    for manifest in manifests {
        manifest.validate().unwrap();
        assert!(manifest
            .operational_status
            .contains("live binding requires later preflight"));
    }
}

#[test]
fn benchmark_reducer_distinguishes_duplicate_and_transport_gap() {
    let mut reducer = BenchmarkReducerState::default();
    assert_eq!(reducer.reduce("1000", 10), BenchmarkReduceOutcome::Accepted);
    assert_eq!(
        reducer.reduce("1000", 11),
        BenchmarkReduceOutcome::Duplicate
    );
    assert_eq!(reducer.reduce("1001", 11), BenchmarkReduceOutcome::Accepted);
    assert_eq!(reducer.reduce("1003", 13), BenchmarkReduceOutcome::Gap);
    assert_eq!(
        (reducer.accepted, reducer.duplicates, reducer.gaps),
        (2, 1, 1)
    );
}

#[test]
fn combined_ingest_recovery_replay_is_deterministic_and_preserves_account_truth() {
    let stimuli = vec![
        ReplayStimulus::Snapshot(10),
        ReplayStimulus::MarketUpdate(11),
        ReplayStimulus::AccountEvent("order_ack".into()),
        ReplayStimulus::Duplicate(11),
        ReplayStimulus::MarketUpdate(14),
        ReplayStimulus::AccountEvent("partial_fill".into()),
        ReplayStimulus::MarketUpdate(15),
        ReplayStimulus::Reconnect,
        ReplayStimulus::AccountEvent("late_fill".into()),
        ReplayStimulus::RecorderPressure,
        ReplayStimulus::DecisionScheduled {
            event_ns: 1_000,
            decision_ns: 1_025,
        },
        ReplayStimulus::Snapshot(20),
        ReplayStimulus::RecorderRecovered,
        ReplayStimulus::MarketUpdate(21),
        ReplayStimulus::AccountEvent("position_reconcile".into()),
    ];
    let first = deterministic_recovery_replay(&stimuli);
    let second = deterministic_recovery_replay(&stimuli);
    assert_eq!(first, second);
    assert_eq!(first.invalid_intervals, [(4, 11)]);
    assert_eq!(
        first.account_events,
        [
            "order_ack",
            "partial_fill",
            "late_fill",
            "position_reconcile"
        ]
    );
    assert_eq!(first.max_decision_age_ns, 25);
    assert_eq!(first.recorder_incomplete_intervals, 1);
}

#[tokio::test]
async fn runtime_lane_parses_strictly_and_owns_gap_reconnect_recovery() {
    let source = Arc::new(SourceConfig {
        id: "kalshi_orderbook_fixture".into(),
        enabled: true,
        transport: TransportConfig::DisabledPlaceholder {
            reason: "offline fixture".into(),
        },
        priority: EventPriority::Critical,
        roles: vec![SourceRole::KalshiMarket],
        queue: QueueConfig {
            max_events: 8,
            max_causal_age_ms: 1_000,
            warn_fraction: Decimal::new(75, 2),
            coalesce_latest: false,
        },
        normalization_profile: "kalshi_book".into(),
        continuity: ContinuityContract {
            sequence_field: Some("seq".into()),
            source_timestamp_field: Some("msg.ts_ms".into()),
            exchange_timestamp_field: None,
            checksum_field: Some("msg.market_id".into()),
            snapshot_recovery_supported: true,
            snapshot_url: Some("offline://snapshot".into()),
            gap_policy: GapPolicy::FetchSnapshotThenResume,
        },
        headers_from_environment: Vec::new(),
    });
    let mut bus = EventBus::new(8);
    let publisher = bus.make_lane(
        source.id.clone(),
        source.priority,
        false,
        source.queue.clone(),
    );
    let mut adapter = ConfigDrivenAdapter::new(
        source,
        CausalClock::default(),
        IdentityBinding::bound("M"),
    )
    .unwrap();

    adapter
        .ingest_frame(
            json!({"type":"orderbook_snapshot","sid":2,"seq":10,"msg":{"market_ticker":"M","market_id":"id","yes_dollars_fp":[["0.3200","10.00"]],"no_dollars_fp":[["0.6000","4.00"]]}}),
            &publisher,
        )
        .unwrap();
    let snapshot = bus.recv().await.unwrap();
    let NormalizedEventKind::CausalIngress(snapshot) = snapshot.kind else {
        panic!("source lane published a non-causal event")
    };
    assert_eq!(snapshot.connection_generation, 1);
    assert_eq!(snapshot.sequence, Some(10));
    assert_eq!(snapshot.continuity.state, ContinuityState::Continuous);
    assert_eq!(snapshot.parser_version, "phase2-v1");
    assert_eq!(snapshot.provenance.raw_frame_sha256.len(), 64);

    adapter
        .ingest_frame(
            json!({"type":"orderbook_delta","sid":2,"seq":11,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.3300","delta_fp":"-2.00","side":"yes","ts":"2026-08-12T18:01:00Z","ts_ms":1786557660000_i64}}),
            &publisher,
        )
        .unwrap();
    let update = bus.recv().await.unwrap();
    assert!(matches!(
        update.kind,
        NormalizedEventKind::CausalIngress(CausalEnvelope {
            continuity: Continuity { state: ContinuityState::Continuous, .. },
            ..
        })
    ));

    let malformed = json!({"type":"orderbook_delta","sid":2,"seq":12,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.3300","delta_fp":"-2.00","side":"yes","ts":"2026-08-12T18:01:00Z","ts_ms":1786557660000_i64,"unsupported":true}});
    assert!(adapter.ingest_frame(malformed, &publisher).is_err());

    assert!(adapter
        .ingest_frame(
            json!({"type":"orderbook_delta","sid":2,"seq":14,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.3400","delta_fp":"1.00","side":"yes","ts":"2026-08-12T18:01:01Z","ts_ms":1786557661000_i64}}),
            &publisher,
        )
        .is_err());
    let gap = bus.recv().await.unwrap();
    assert!(matches!(
        gap.kind,
        NormalizedEventKind::CausalIngress(CausalEnvelope {
            continuity: Continuity { state: ContinuityState::Gap, .. },
            ..
        })
    ));

    adapter.recover(&publisher).await.unwrap();
    assert!(adapter
        .ingest_frame(
            json!({"type":"orderbook_delta","sid":2,"seq":15,"msg":{"market_ticker":"M","market_id":"id","price_dollars":"0.3500","delta_fp":"1.00","side":"yes","ts":"2026-08-12T18:01:02Z","ts_ms":1786557662000_i64}}),
            &publisher,
        )
        .is_err());
    let invalid = bus.recv().await.unwrap();
    let NormalizedEventKind::CausalIngress(invalid) = invalid.kind else {
        panic!("source lane published a non-causal event")
    };
    assert_eq!(invalid.connection_generation, 2);
    assert_eq!(
        invalid.continuity.state,
        ContinuityState::InvalidUntilSnapshot
    );

    adapter
        .ingest_frame(
            json!({"type":"orderbook_snapshot","sid":2,"seq":20,"msg":{"market_ticker":"M","market_id":"id2","yes_dollars_fp":[["0.3500","9.00"]],"no_dollars_fp":[["0.6200","5.00"]]}}),
            &publisher,
        )
        .unwrap();
    let recovered = bus.recv().await.unwrap();
    let NormalizedEventKind::CausalIngress(recovered) = recovered.kind else {
        panic!("source lane published a non-causal event")
    };
    assert_eq!(recovered.connection_generation, 2);
    assert_eq!(recovered.continuity.state, ContinuityState::Continuous);
}

struct AlwaysFailAdapter {
    recoveries: Arc<AtomicUsize>,
}

#[async_trait]
impl SourceAdapter for AlwaysFailAdapter {
    async fn run_once(
        &mut self,
        _publisher: &kalshi_hype_dual_momentum_bot::event_bus::LanePublisher,
    ) -> Result<()> {
        anyhow::bail!("offline injected transport failure")
    }

    async fn recover(
        &mut self,
        _publisher: &kalshi_hype_dual_momentum_bot::event_bus::LanePublisher,
    ) -> Result<()> {
        self.recoveries.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn supervisor_automatically_recovers_a_failed_source_lane() {
    let source = Arc::new(SourceConfig {
        id: "failing_fixture_lane".into(),
        enabled: true,
        transport: TransportConfig::DisabledPlaceholder {
            reason: "offline fixture".into(),
        },
        priority: EventPriority::Critical,
        roles: vec![SourceRole::KalshiMarket],
        queue: QueueConfig {
            max_events: 16,
            max_causal_age_ms: 1_000,
            warn_fraction: Decimal::new(75, 2),
            coalesce_latest: false,
        },
        normalization_profile: "kalshi_book".into(),
        continuity: ContinuityContract {
            sequence_field: Some("seq".into()),
            source_timestamp_field: None,
            exchange_timestamp_field: None,
            checksum_field: None,
            snapshot_recovery_supported: true,
            snapshot_url: Some("offline://snapshot".into()),
            gap_policy: GapPolicy::FetchSnapshotThenResume,
        },
        headers_from_environment: Vec::new(),
    });
    let bus = EventBus::new(64);
    let publisher = bus.make_lane(
        source.id.clone(),
        source.priority,
        false,
        source.queue.clone(),
    );
    let recoveries = Arc::new(AtomicUsize::new(0));
    let adapter = AlwaysFailAdapter {
        recoveries: recoveries.clone(),
    };
    let (command_tx, command_rx) = tokio::sync::watch::channel(LaneCommand::Run);
    let supervisor = LaneSupervisor::new(
        source,
        adapter,
        publisher,
        command_rx,
        Duration::from_millis(1),
        Duration::from_millis(2),
        CausalClock::default(),
    );
    let task = tokio::spawn(supervisor.run());

    tokio::time::timeout(Duration::from_secs(1), async {
        while recoveries.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    command_tx.send(LaneCommand::Stop).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    assert!(recoveries.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn runtime_account_capacity_is_prioritized_during_market_burst() {
    let mut bus = EventBus::new(32);
    let queue = QueueConfig {
        max_events: 16,
        max_causal_age_ms: 1_000,
        warn_fraction: Decimal::new(75, 2),
        coalesce_latest: false,
    };
    let market = bus.make_lane(
        "market_burst".into(),
        EventPriority::Protected,
        false,
        queue.clone(),
    );
    let account = bus.make_lane(
        "account_truth".into(),
        EventPriority::Critical,
        true,
        queue,
    );
    for index in 0..12 {
        market.publish(fixture_health_event("market_burst", index)).unwrap();
    }
    account
        .publish(fixture_health_event("account_truth", 100))
        .unwrap();
    account
        .publish(fixture_health_event("account_truth", 101))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    assert_eq!(bus.recv().await.unwrap().metadata.source_id, "account_truth");
    assert_eq!(bus.recv().await.unwrap().metadata.source_id, "account_truth");
    let mut market_versions = Vec::new();
    for _ in 0..12 {
        market_versions.push(bus.recv().await.unwrap().metadata.sequence.unwrap());
    }
    assert_eq!(market_versions, (0..12).collect::<Vec<_>>());
}

fn fixture_health_event(source_id: &str, sequence: u64) -> NormalizedEvent {
    let receive_time = Utc.timestamp_millis_opt(1_710_000_000_000).unwrap();
    NormalizedEvent {
        metadata: EventMetadata {
            event_id: Uuid::new_v4(),
            source_id: source_id.into(),
            connection_id: format!("{source_id}-fixture"),
            priority: EventPriority::Critical,
            roles: Vec::new(),
            source_time: None,
            exchange_time: None,
            receive_time,
            receive_unix_ns: 1_710_000_000_000_000_000,
            monotonic_ns: sequence,
            sequence: Some(sequence),
            continuity: DomainContinuityState::Continuous,
            queue_age_ms: 0,
            parents: Vec::new(),
            schema_version: 1,
        },
        kind: NormalizedEventKind::SourceHealth(SourceHealthEvent {
            source_id: source_id.into(),
            state: SourceHealthState::Healthy,
            detail: "offline fixture".into(),
            last_good_sequence: Some(sequence),
            oldest_queued_age_ms: 0,
        }),
    }
}
