use std::collections::{BTreeMap, BTreeSet};

use market_data::{
    AdmissionError, AuthoritativePrivateSnapshot, CausalClocks, DataPlaneError, DeliverySemantics,
    Engine, MAX_IDENTITY_BYTES, MAX_OPEN_ORDERS, MAX_ORDERED_EVENTS_PER_PROFILE,
    MAX_PRIVATE_PAYLOAD_BYTES, MAX_PUBLIC_PAYLOAD_BYTES, MAX_RETAINED_PUBLIC_PAYLOAD_BYTES,
    PrivateAdmission, PrivateClocks, PrivateError, PrivateEventEnvelope, PrivateFactKind,
    PrivateMode, PrivateSnapshotSection, ProfileDataPlane, PublicAdmission, SOURCE_CONTRACTS,
    SourceEnvelope, authoritative_private_snapshot_digest, contract_by_id,
    private_event_envelope_digest, shared_payload, shared_payload_digest,
};
use strategies::production::CoreError;
use strategies::runtime_data_plane::{
    ConcreteProductionCore, ProductionProfileRuntime, RuntimeBindingError, all_runtime_engines,
};

fn public_envelope(
    contract_id: &'static str,
    generation: u64,
    sequence: u64,
    admission_ns: u64,
    snapshot: bool,
    body: &str,
) -> SourceEnvelope<market_data::SharedPayload> {
    let payload = shared_payload(body.as_bytes().to_vec());
    SourceEnvelope {
        contract_id,
        instrument_id: format!("{contract_id}-instrument"),
        schema_version: 1,
        connection_generation: generation,
        sequence,
        clocks: CausalClocks {
            source_event_ms: None,
            source_publication_ms: None,
            local_receive_ns: admission_ns.saturating_sub(2),
            local_retrieval_ns: admission_ns.saturating_sub(1),
            local_admission_ns: admission_ns,
        },
        payload_digest: shared_payload_digest(&payload),
        payload,
        snapshot,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    }
}

fn private_event(
    contract_id: &'static str,
    generation: u64,
    sequence: u64,
    admission_ns: u64,
    kind: PrivateFactKind,
) -> PrivateEventEnvelope {
    let payload = shared_payload(format!("private-{generation}-{sequence}-{kind:?}").into_bytes());
    let mut event = PrivateEventEnvelope {
        contract_id,
        account_id: "account-1".to_owned(),
        connection_generation: generation,
        sequence,
        identity: format!("event-{generation}-{sequence}"),
        clocks: PrivateClocks {
            decision_ns: Some(admission_ns.saturating_sub(4)),
            send_ns: Some(admission_ns.saturating_sub(3)),
            acknowledgement_ns: admission_ns.saturating_sub(1),
            admission_ns,
        },
        kind,
        payload_digest: [0; 32],
        payload,
    };
    event.payload_digest = private_event_envelope_digest(&event);
    event
}

fn private_snapshot(
    contract_id: &'static str,
    generation: u64,
    last_sequence: u64,
    version: u64,
    admission_ns: u64,
    open_increasing_order_ids: Vec<String>,
) -> AuthoritativePrivateSnapshot {
    let payload = shared_payload(
        format!("snapshot-{generation}-{last_sequence}-{version}-{admission_ns}").into_bytes(),
    );
    let mut snapshot = AuthoritativePrivateSnapshot {
        contract_id,
        account_id: "account-1".to_owned(),
        connection_generation: generation,
        last_sequence,
        snapshot_version: version,
        admission_ns,
        payload_digest: [0; 32],
        payload,
        complete_sections: BTreeMap::from([
            (PrivateSnapshotSection::Orders, [1; 32]),
            (PrivateSnapshotSection::Fills, [2; 32]),
            (PrivateSnapshotSection::Positions, [3; 32]),
            (PrivateSnapshotSection::Settlements, [4; 32]),
        ]),
        account_consistent: true,
        open_increasing_order_ids,
    };
    snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
    snapshot
}

fn private_contract_id(plane: &ProfileDataPlane) -> &'static str {
    plane
        .expected_contract_ids()
        .into_iter()
        .find(|contract_id| {
            contract_by_id(contract_id)
                .is_some_and(|contract| contract.delivery == DeliverySemantics::LosslessPrivate)
        })
        .expect("profile has one private contract")
}

#[test]
fn row8_public_delivery_consistent_cut_and_transactionality() {
    let mut plane = ProfileDataPlane::new(Engine::BtcLatencyRescue).unwrap();

    assert_eq!(
        plane
            .admit_public(public_envelope("B02", 1, 1, 10, true, "book-1"))
            .unwrap(),
        PublicAdmission::AcceptedLatest
    );
    assert_eq!(
        plane
            .admit_public(public_envelope("B02", 1, 2, 20, false, "book-2"))
            .unwrap(),
        PublicAdmission::AcceptedLatest
    );
    assert_eq!(
        plane
            .admit_public(public_envelope("B37", 1, 1, 11, true, "trade-1"))
            .unwrap(),
        PublicAdmission::AcceptedOrdered
    );
    assert_eq!(
        plane
            .admit_public(public_envelope("B37", 1, 2, 21, false, "trade-2"))
            .unwrap(),
        PublicAdmission::AcceptedOrdered
    );

    let stale_prepared = plane.prepare_cut(30).unwrap();
    assert_eq!(
        stale_prepared
            .parents
            .iter()
            .find(|parent| parent.contract_id == "B02")
            .unwrap()
            .sequence,
        2
    );
    assert_eq!(
        stale_prepared
            .ordered_events
            .iter()
            .filter(|event| event.contract_id == "B37")
            .count(),
        2
    );

    plane
        .admit_public(public_envelope("B02", 1, 3, 29, false, "book-3"))
        .unwrap();
    assert!(matches!(
        plane.commit_cut(stale_prepared),
        Err(DataPlaneError::CutChanged)
    ));

    let current = plane.prepare_cut(30).unwrap();
    plane.commit_cut(current).unwrap();
    assert_eq!(plane.retained_ordered_events(), 0);
    assert_eq!(
        plane
            .admit_public(public_envelope("B37", 1, 2, 99, false, "trade-2"))
            .unwrap(),
        PublicAdmission::Duplicate
    );
    assert_eq!(plane.retained_ordered_events(), 0);

    plane
        .admit_public(public_envelope("B02", 1, 4, 100, false, "book-4"))
        .unwrap();
    assert!(matches!(
        plane.prepare_cut(90),
        Err(DataPlaneError::InvalidCut)
    ));
}

#[test]
fn row8_public_overflow_gap_and_exact_next_recovery() {
    let mut plane = ProfileDataPlane::with_capacities(Engine::BtcIncrementalState, 2, 4).unwrap();
    plane
        .admit_public(public_envelope("B37", 1, 1, 10, true, "event-1"))
        .unwrap();
    plane
        .admit_public(public_envelope("B37", 1, 2, 20, false, "event-2"))
        .unwrap();
    assert!(matches!(
        plane.admit_public(public_envelope("B37", 1, 3, 30, false, "event-3")),
        Err(DataPlaneError::PublicOverflow {
            contract_id: "B37",
            capacity: 2
        })
    ));
    assert_eq!(plane.retained_ordered_events(), 0);
    assert!(matches!(
        plane.admit_public(public_envelope("B37", 1, 4, 40, true, "same-generation")),
        Err(DataPlaneError::RecoverySnapshotRequired { contract_id: "B37" })
    ));
    assert!(matches!(
        plane.admit_public(public_envelope("B37", 2, 1, 50, false, "not-snapshot")),
        Err(DataPlaneError::RecoverySnapshotRequired { contract_id: "B37" })
    ));
    assert_eq!(
        plane
            .admit_public(public_envelope("B37", 2, 1, 60, true, "recovered"))
            .unwrap(),
        PublicAdmission::RecoveredOrdered
    );
    let cut = plane.prepare_cut(61).unwrap();
    assert_eq!(
        cut.ordered_events
            .iter()
            .filter(|event| event.contract_id == "B37")
            .count(),
        1
    );
    assert!(!cut.mandatory_invalid.contains(&"B37"));
    plane.commit_cut(cut).unwrap();

    let mut explicit_gap = public_envelope("B37", 2, 2, 70, false, "gap-marker");
    explicit_gap.gap = true;
    assert!(matches!(
        plane.admit_public(explicit_gap),
        Err(DataPlaneError::Admission {
            source: AdmissionError::SequenceGap,
            ..
        })
    ));
    assert_eq!(plane.retained_ordered_events(), 0);
    assert_eq!(
        plane
            .admit_public(public_envelope("B37", 3, 1, 80, true, "gap-recovered"))
            .unwrap(),
        PublicAdmission::RecoveredOrdered
    );
    let recovered_cut = plane.prepare_cut(81).unwrap();
    assert_eq!(
        recovered_cut
            .ordered_events
            .iter()
            .filter(|event| event.contract_id == "B37")
            .count(),
        1
    );
}

#[test]
fn row8_private_reconciliation_matrix_is_fail_closed() {
    let mut plane = ProfileDataPlane::with_capacities(Engine::BtcExecutionOwner, 8, 16).unwrap();
    let private_id = private_contract_id(&plane);
    assert_eq!(
        plane.private_readiness().mode,
        PrivateMode::OffReconcileRequired
    );

    let initial = plane
        .reconcile_private(private_snapshot(private_id, 1, 0, 1, 10, Vec::new()))
        .unwrap();
    assert!(initial.applies_truth() && initial.rereads_target());
    assert!(initial.allows_increase());

    let full_event = private_event(private_id, 1, 1, 20, PrivateFactKind::DefinitiveFullFill);
    let full = plane.admit_private(full_event.clone()).unwrap();
    let PrivateAdmission::Accepted(full) = full else {
        panic!("new full fill must be retained");
    };
    assert!(full.applies_truth() && full.rereads_target());
    assert!(!full.requires_authoritative_reconcile());

    let mut replayed_full = full_event;
    replayed_full.clocks.admission_ns = 99;
    let duplicate = plane.admit_private(replayed_full).unwrap();
    let PrivateAdmission::Duplicate(duplicate) = duplicate else {
        panic!("exact replay must collapse");
    };
    assert!(!duplicate.applies_truth() && !duplicate.rereads_target());

    let partial = plane
        .admit_private(private_event(
            private_id,
            1,
            2,
            30,
            PrivateFactKind::PartialFill,
        ))
        .unwrap();
    let PrivateAdmission::Accepted(partial) = partial else {
        panic!("partial fill must be retained");
    };
    assert!(partial.applies_truth() && partial.reevaluates_same_action_generation());

    for (sequence, kind) in [
        (3, PrivateFactKind::DefinitiveReject),
        (4, PrivateFactKind::DefinitiveCancel),
    ] {
        let accepted = plane
            .admit_private(private_event(
                private_id,
                1,
                sequence,
                30 + sequence * 10,
                kind,
            ))
            .unwrap();
        let PrivateAdmission::Accepted(directive) = accepted else {
            panic!("definitive private fact must be retained");
        };
        assert!(directive.applies_truth() && directive.rereads_target());
    }

    let timeout = plane
        .admit_private(private_event(
            private_id,
            1,
            5,
            80,
            PrivateFactKind::TimeoutAmbiguous,
        ))
        .unwrap();
    let PrivateAdmission::Accepted(timeout) = timeout else {
        panic!("timeout must be retained");
    };
    assert!(timeout.cancels_known_increases() && timeout.requires_authoritative_reconcile());
    assert!(!timeout.applies_truth() && !timeout.allows_increase());
    assert_eq!(plane.private_readiness().mode, PrivateMode::Ambiguous);

    let retained_while_blocked = plane
        .admit_private(private_event(
            private_id,
            1,
            6,
            90,
            PrivateFactKind::DefinitiveFullFill,
        ))
        .unwrap();
    let PrivateAdmission::Accepted(retained_while_blocked) = retained_while_blocked else {
        panic!("post-timeout truth must remain retained");
    };
    assert!(!retained_while_blocked.applies_truth());
    assert_eq!(plane.retained_private_events(), 6);

    assert!(matches!(
        plane.reconcile_private(private_snapshot(private_id, 1, 6, 2, 80, Vec::new())),
        Err(DataPlaneError::Private(PrivateError::StaleSnapshot))
    ));
    let cancel = plane
        .reconcile_private(private_snapshot(
            private_id,
            1,
            6,
            2,
            100,
            vec!["increase-1".to_owned()],
        ))
        .unwrap();
    assert!(cancel.cancels_known_increases() && cancel.requires_authoritative_reconcile());
    assert_eq!(cancel.open_increasing_order_ids, ["increase-1"]);
    assert_eq!(
        plane.private_readiness().mode,
        PrivateMode::OffReconcileRequired
    );

    let reconciled = plane
        .reconcile_private(private_snapshot(private_id, 1, 6, 3, 110, Vec::new()))
        .unwrap();
    assert!(reconciled.applies_truth() && reconciled.allows_increase());
    assert_eq!(plane.private_readiness().mode, PrivateMode::Ready);
    assert_eq!(plane.retained_private_events(), 0);

    let gap = plane
        .admit_private(private_event(
            private_id,
            1,
            8,
            120,
            PrivateFactKind::OrderUpdate,
        ))
        .unwrap();
    let PrivateAdmission::Accepted(gap) = gap else {
        panic!("event after a gap remains retained");
    };
    assert!(gap.requires_authoritative_reconcile() && !gap.allows_increase());
    assert_eq!(
        plane.private_readiness().mode,
        PrivateMode::OffReconcileRequired
    );
    plane
        .reconcile_private(private_snapshot(private_id, 1, 8, 4, 130, Vec::new()))
        .unwrap();

    let reconnect = plane
        .admit_private(private_event(
            private_id,
            2,
            1,
            140,
            PrivateFactKind::OrderUpdate,
        ))
        .unwrap();
    let PrivateAdmission::Accepted(reconnect) = reconnect else {
        panic!("new connection fact remains retained");
    };
    assert!(reconnect.requires_authoritative_reconcile());
    plane
        .reconcile_private(private_snapshot(private_id, 2, 1, 5, 150, Vec::new()))
        .unwrap();

    let restart = plane.mark_restart(160);
    assert!(restart.cancels_known_increases() && restart.requires_authoritative_reconcile());
    let mut incomplete = private_snapshot(private_id, 2, 1, 6, 170, Vec::new());
    incomplete
        .complete_sections
        .remove(&PrivateSnapshotSection::Fills);
    incomplete.payload_digest = authoritative_private_snapshot_digest(&incomplete);
    assert!(matches!(
        plane.reconcile_private(incomplete),
        Err(DataPlaneError::Private(PrivateError::IncompleteSnapshot))
    ));
    plane
        .reconcile_private(private_snapshot(private_id, 2, 1, 6, 180, Vec::new()))
        .unwrap();
    assert_eq!(plane.private_readiness().mode, PrivateMode::Ready);
}

#[test]
fn row8_private_overflow_preserves_prior_truth_until_reconcile() {
    let mut plane = ProfileDataPlane::with_capacities(Engine::DogeLeanForecaster, 2, 2).unwrap();
    let private_id = private_contract_id(&plane);
    plane
        .reconcile_private(private_snapshot(private_id, 1, 0, 1, 10, Vec::new()))
        .unwrap();
    for sequence in 1..=2 {
        plane
            .admit_private(private_event(
                private_id,
                1,
                sequence,
                10 + sequence * 10,
                PrivateFactKind::OrderUpdate,
            ))
            .unwrap();
    }
    assert!(matches!(
        plane.admit_private(private_event(
            private_id,
            1,
            3,
            40,
            PrivateFactKind::PartialFill,
        )),
        Err(DataPlaneError::Private(PrivateError::Overflow(2)))
    ));
    assert_eq!(plane.retained_private_events(), 2);
    let readiness = plane.private_readiness();
    assert_eq!(readiness.mode, PrivateMode::OffReconcileRequired);
    assert!(!readiness.allows_increase());
    assert!(readiness.allows_reduction());
    assert!(matches!(
        plane.reconcile_private(private_snapshot(private_id, 1, 3, 2, 40, Vec::new())),
        Err(DataPlaneError::Private(PrivateError::StaleSnapshot))
    ));
    plane
        .reconcile_private(private_snapshot(private_id, 1, 3, 2, 41, Vec::new()))
        .unwrap();
    assert_eq!(plane.retained_private_events(), 0);
    assert_eq!(plane.private_readiness().mode, PrivateMode::Ready);
}

#[test]
fn row8_frozen_runtime_consumers_bind_catalog_and_real_cores() {
    let engines = all_runtime_engines();
    assert_eq!(engines.len(), 11);
    let mut observed_engines = BTreeSet::new();
    let mut observed_contracts = BTreeSet::new();

    for (profile_index, engine) in engines.into_iter().enumerate() {
        let mut runtime = ProductionProfileRuntime::new(engine).unwrap();
        assert!(observed_engines.insert(runtime.profile().engine_id));
        assert_eq!(runtime.core().engine(), engine);
        assert_eq!(runtime.binding().engine_id, runtime.profile().engine_id);
        let engine_id = runtime.profile().engine_id;

        let contract_ids = runtime.data_plane().expected_contract_ids();
        for contract_id in &contract_ids {
            observed_contracts.insert(*contract_id);
        }
        let private_id = private_contract_id(runtime.data_plane());
        let public_ids: Vec<_> = contract_ids
            .into_iter()
            .filter(|contract_id| *contract_id != private_id)
            .collect();
        for (source_index, contract_id) in public_ids.into_iter().enumerate() {
            let admission_ns = 100 + source_index as u64;
            runtime
                .data_plane_mut()
                .admit_public(public_envelope(
                    contract_id,
                    1,
                    1,
                    admission_ns,
                    true,
                    &format!("{engine_id}-{contract_id}"),
                ))
                .unwrap();
        }
        runtime
            .data_plane_mut()
            .reconcile_private(private_snapshot(
                private_id,
                1,
                0,
                1,
                1_000 + profile_index as u64,
                Vec::new(),
            ))
            .unwrap();
        let cut = runtime.prepare_cut(2_000 + profile_index as u64).unwrap();
        assert!(cut.mandatory_invalid.is_empty());
        assert!(cut.exposure_increase_allowed && cut.reduction_allowed);
        assert_eq!(
            cut.parents.len() + 1,
            runtime.data_plane().expected_contract_ids().len()
        );
        runtime.commit_cut(cut).unwrap();
        assert_eq!(runtime.data_plane().retained_ordered_events(), 0);
        assert_eq!(
            runtime
                .data_plane()
                .latest_cut()
                .expect("committed core cut")
                .profile
                .engine_id,
            runtime.binding().engine_id
        );
    }

    assert_eq!(observed_engines.len(), 11);
    let expected_contracts = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| {
            contract
                .consumers
                .iter()
                .any(|engine| engines.contains(engine))
        })
        .map(|contract| contract.id)
        .collect::<BTreeSet<_>>();
    assert_eq!(observed_contracts, expected_contracts);

    let mut first = ProductionProfileRuntime::new(Engine::SolOracleImitation).unwrap();
    let second = ProductionProfileRuntime::new(Engine::SolOracleImitation).unwrap();
    first
        .data_plane_mut()
        .admit_public(public_envelope("SL01", 1, 1, 10, true, "first-only"))
        .unwrap();
    assert!(
        first
            .prepare_cut(20)
            .unwrap()
            .parents
            .iter()
            .any(|parent| parent.contract_id == "SL01")
    );
    assert!(
        second
            .prepare_cut(20)
            .unwrap()
            .parents
            .iter()
            .all(|parent| parent.contract_id != "SL01")
    );
}

#[test]
fn selected_three_abc_frozen_runtime_construction_is_fail_closed() {
    for engine in [
        Engine::BtcLatencyRescue,
        Engine::DogeAggressiveExtremum,
        Engine::SolFlowExhaustion,
    ] {
        assert!(matches!(
            ProductionProfileRuntime::new(engine),
            Err(RuntimeBindingError::SelectedExecutableLegOwned(actual)) if actual == engine
        ));
        assert!(matches!(
            ProductionProfileRuntime::new_with_active_conditionals(engine, std::iter::empty()),
            Err(RuntimeBindingError::SelectedExecutableLegOwned(actual)) if actual == engine
        ));
        assert!(matches!(
            ConcreteProductionCore::new(engine),
            Err(CoreError::Inactive)
        ));
    }
    assert!(all_runtime_engines().into_iter().all(|engine| !matches!(
        engine,
        Engine::BtcLatencyRescue | Engine::DogeAggressiveExtremum | Engine::SolFlowExhaustion
    )));
}

#[test]
fn row8_rollover_blocks_increase_until_new_private_authority() {
    let mut runtime = ProductionProfileRuntime::new(Engine::SolOracleImitation).unwrap();
    let private_id = private_contract_id(runtime.data_plane());
    runtime
        .data_plane_mut()
        .reconcile_private(private_snapshot(private_id, 1, 0, 1, 10, Vec::new()))
        .unwrap();
    let before = runtime.prepare_cut(20).unwrap();
    assert_eq!(before.contract_generation, 1);
    runtime.commit_cut(before).unwrap();

    let directive = runtime
        .data_plane_mut()
        .advance_contract_generation(2, 30)
        .unwrap();
    assert!(directive.requires_authoritative_reconcile() && directive.cancels_known_increases());
    let blocked = runtime.prepare_cut(31).unwrap();
    assert_eq!(blocked.contract_generation, 2);
    assert!(!blocked.exposure_increase_allowed && blocked.reduction_allowed);
    assert!(matches!(
        runtime.data_plane_mut().reconcile_private(private_snapshot(
            private_id,
            1,
            0,
            2,
            30,
            Vec::new(),
        )),
        Err(DataPlaneError::Private(PrivateError::StaleSnapshot))
    ));
    runtime
        .data_plane_mut()
        .reconcile_private(private_snapshot(private_id, 1, 0, 2, 32, Vec::new()))
        .unwrap();
    assert_eq!(
        runtime.data_plane().private_readiness().mode,
        PrivateMode::Ready
    );
}

#[test]
fn row8_invalid_public_and_private_payloads_do_not_shadow_truth() {
    let mut plane = ProfileDataPlane::new(Engine::BtcFamilyFusion).unwrap();
    plane
        .admit_public(public_envelope("B02", 1, 1, 10, true, "valid"))
        .unwrap();
    let mut malformed = public_envelope("B02", 1, 2, 20, false, "malformed");
    malformed.parse_valid = false;
    assert!(matches!(
        plane.admit_public(malformed),
        Err(DataPlaneError::Admission {
            source: AdmissionError::InvalidPayload,
            ..
        })
    ));
    assert_eq!(
        plane
            .prepare_cut(21)
            .unwrap()
            .parents
            .iter()
            .find(|parent| parent.contract_id == "B02")
            .unwrap()
            .sequence,
        1
    );

    let private_id = private_contract_id(&plane);
    plane
        .reconcile_private(private_snapshot(private_id, 1, 0, 1, 30, Vec::new()))
        .unwrap();
    let mut invalid = private_event(private_id, 1, 1, 40, PrivateFactKind::OrderUpdate);
    invalid.payload_digest = [7; 32];
    assert!(matches!(
        plane.admit_private(invalid),
        Err(DataPlaneError::Private(PrivateError::DigestMismatch))
    ));
    assert_eq!(plane.private_readiness().mode, PrivateMode::Ready);
    assert_eq!(plane.retained_private_events(), 0);
}

#[test]
fn row8_resource_byte_identity_and_profile_caps_fail_closed() {
    let mut plane = ProfileDataPlane::new(Engine::BtcLatencyRescue).unwrap();
    let oversized = "x".repeat(MAX_PUBLIC_PAYLOAD_BYTES + 1);
    assert!(matches!(
        plane.admit_public(public_envelope("B02", 1, 1, 10, true, &oversized)),
        Err(DataPlaneError::PayloadTooLarge {
            contract_id: "B02",
            ..
        })
    ));
    let mut long_identity = public_envelope("B02", 1, 1, 10, true, "bounded");
    long_identity.instrument_id = "i".repeat(MAX_IDENTITY_BYTES + 1);
    assert!(matches!(
        plane.admit_public(long_identity),
        Err(DataPlaneError::IdentityTooLong { contract_id: "B02" })
    ));

    let private_id = private_contract_id(&plane);
    let mut private = private_event(private_id, 1, 1, 20, PrivateFactKind::OrderUpdate);
    private.payload = shared_payload(vec![1; MAX_PRIVATE_PAYLOAD_BYTES + 1]);
    private.payload_digest = private_event_envelope_digest(&private);
    assert!(matches!(
        plane.admit_private(private),
        Err(DataPlaneError::Private(PrivateError::InvalidIdentity))
    ));
    let mut too_many_orders = private_snapshot(private_id, 1, 0, 1, 30, Vec::new());
    too_many_orders.open_increasing_order_ids = (0..=MAX_OPEN_ORDERS)
        .map(|index| format!("order-{index:03}"))
        .collect();
    too_many_orders.payload_digest = authoritative_private_snapshot_digest(&too_many_orders);
    assert!(matches!(
        plane.reconcile_private(too_many_orders),
        Err(DataPlaneError::Private(PrivateError::InvalidIdentity))
    ));

    let mut bytes_plane = ProfileDataPlane::new(Engine::BtcIncrementalState).unwrap();
    let maximal = "p".repeat(MAX_PUBLIC_PAYLOAD_BYTES);
    let events_at_byte_cap = MAX_RETAINED_PUBLIC_PAYLOAD_BYTES / MAX_PUBLIC_PAYLOAD_BYTES;
    for sequence in 1..=events_at_byte_cap as u64 {
        bytes_plane
            .admit_public(public_envelope(
                "B37",
                1,
                sequence,
                100 + sequence,
                sequence == 1,
                &maximal,
            ))
            .unwrap();
    }
    assert_eq!(
        bytes_plane.retained_public_payload_bytes(),
        MAX_RETAINED_PUBLIC_PAYLOAD_BYTES
    );
    assert!(matches!(
        bytes_plane.admit_public(public_envelope(
            "B37",
            1,
            events_at_byte_cap as u64 + 1,
            1_000,
            false,
            &maximal,
        )),
        Err(DataPlaneError::PublicBytesOverflow {
            capacity: MAX_RETAINED_PUBLIC_PAYLOAD_BYTES
        })
    ));

    let mut event_plane = ProfileDataPlane::new(Engine::BtcDualClock).unwrap();
    let ordered_ids: Vec<_> = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| {
            contract.consumers.contains(&Engine::BtcDualClock)
                && contract.delivery == DeliverySemantics::OrderedEvents
        })
        .map(|contract| contract.id)
        .take(3)
        .collect();
    assert_eq!(ordered_ids.len(), 3);
    let per_source = MAX_ORDERED_EVENTS_PER_PROFILE / 2;
    for (source_index, contract_id) in ordered_ids.iter().take(2).enumerate() {
        for sequence in 1..=per_source as u64 {
            event_plane
                .admit_public(public_envelope(
                    contract_id,
                    1,
                    sequence,
                    10_000 + source_index as u64 * 3_000 + sequence,
                    sequence == 1,
                    "e",
                ))
                .unwrap();
        }
    }
    assert_eq!(
        event_plane.retained_ordered_events(),
        MAX_ORDERED_EVENTS_PER_PROFILE
    );
    assert!(matches!(
        event_plane.admit_public(public_envelope(
            ordered_ids[2],
            1,
            1,
            20_000,
            true,
            "overflow",
        )),
        Err(DataPlaneError::PublicEventTotalOverflow {
            capacity: MAX_ORDERED_EVENTS_PER_PROFILE
        })
    ));
}
