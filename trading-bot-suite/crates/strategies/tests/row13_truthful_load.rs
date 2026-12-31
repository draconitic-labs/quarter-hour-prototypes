use market_data::{Engine, PublicAdmission};
use strategies::load_harness::{LoadHarnessError, TransportHealth, TruthfulLoadHarness};

const BASE_CUT_NS: u64 = 200_000_000_000;

#[test]
fn row13_all_profiles_process_distinct_input_driven_short_load() {
    let mut harness = TruthfulLoadHarness::bootstrap(BASE_CUT_NS).expect("frozen-runtime boot");
    let engines = harness.engines();
    assert_eq!(engines.len(), 11);
    assert_eq!(harness.total_productive_calculations(), 11);

    for (index, engine) in engines.into_iter().enumerate() {
        let contract_id = harness.public_contract_ids(engine)[0];
        let first_admission = BASE_CUT_NS + 10_000_000 + index as u64 * 1_000_000;
        let first = harness
            .apply_public_update(engine, contract_id, first_admission)
            .unwrap_or_else(|error| panic!("{engine:?} first truthful update: {error}"));
        let second = harness
            .apply_public_update(engine, contract_id, first_admission + 1_000_000)
            .unwrap_or_else(|error| panic!("{engine:?} second truthful update: {error}"));
        assert_eq!((first.source_sequence, second.source_sequence), (2, 3));
        assert!(first.source_admission_ns < second.source_admission_ns);
        assert_ne!(first.payload_digest, second.payload_digest);
        assert_ne!(first.cut_digest, second.cut_digest);
        assert_ne!(first.calculation_digest, second.calculation_digest);
        assert!(!first.target_id.is_empty());
        assert!(!first.action_id.is_empty());
        assert!(first.actionable_age_ns > 0);

        let snapshot = harness.snapshot(engine).expect("profile load truth");
        assert_eq!(snapshot.productive.calculations, 3);
        assert_eq!(snapshot.productive.targets_published, 3);
        assert_eq!(snapshot.productive.actions_selected, 3);
        assert_eq!(
            snapshot.productive.public_admissions,
            harness.public_contract_ids(engine).len() as u64 + 2
        );
        assert_eq!(snapshot.productive.last_source_sequence, 3);
        assert_eq!(snapshot.heartbeat_count, 0);
    }
    assert_eq!(harness.total_productive_calculations(), 33);
    assert_eq!(harness.total_heartbeats(), 0);
}

#[test]
fn row13_heartbeat_duplicate_and_alias_cannot_count_as_productive_work() {
    let mut harness = TruthfulLoadHarness::bootstrap(BASE_CUT_NS).expect("frozen-runtime boot");
    let engine = Engine::BtcIncrementalState;
    let contract_id = harness.public_contract_ids(engine)[0];
    let before = harness.snapshot(engine).unwrap();

    harness
        .pulse_heartbeat(engine, 1, BASE_CUT_NS + 1_000_000, TransportHealth::Down)
        .expect("separate health heartbeat");
    assert_eq!(
        harness.replay_last_public(engine, contract_id).unwrap(),
        PublicAdmission::Duplicate
    );
    assert!(matches!(
        harness.reject_aliased_state_update(engine, contract_id, BASE_CUT_NS + 2_000_000),
        Err(LoadHarnessError::HeartbeatAlias)
    ));

    let after = harness.snapshot(engine).unwrap();
    assert_eq!(
        after.productive.public_admissions,
        before.productive.public_admissions
    );
    assert_eq!(
        after.productive.calculations,
        before.productive.calculations
    );
    assert_eq!(
        after.productive.targets_published,
        before.productive.targets_published
    );
    assert_eq!(
        after.productive.actions_selected,
        before.productive.actions_selected
    );
    assert_eq!(
        after.productive.last_calculation_digest,
        before.productive.last_calculation_digest
    );
    assert_eq!(
        after.productive.last_target_id,
        before.productive.last_target_id
    );
    assert_eq!(
        after.productive.last_action_id,
        before.productive.last_action_id
    );
    assert_eq!(after.productive.duplicate_replays, 1);
    assert_eq!(after.productive.aliased_state_rejections, 1);
    assert_eq!(after.heartbeat_count, 1);
    assert_eq!(after.health.transport, TransportHealth::Down);
    assert_eq!(harness.total_productive_calculations(), 11);
    assert_eq!(harness.total_heartbeats(), 1);
}

#[test]
fn row13_actionable_age_uses_oldest_mandatory_parent_not_heartbeat_or_loop_time() {
    let mut harness = TruthfulLoadHarness::bootstrap(BASE_CUT_NS).expect("frozen-runtime boot");
    let engine = Engine::BtcIncrementalState;
    let contract_id = harness.public_contract_ids(engine)[0];
    let before = harness.snapshot(engine).unwrap();
    assert!(before.productive.actionable_age_ns > 0);

    harness
        .pulse_heartbeat(
            engine,
            1,
            BASE_CUT_NS + 5_000_000,
            TransportHealth::Degraded,
        )
        .unwrap();
    let after_heartbeat = harness.snapshot(engine).unwrap();
    assert_eq!(
        after_heartbeat.productive.actionable_age_ns,
        before.productive.actionable_age_ns
    );
    assert_eq!(
        after_heartbeat.productive.last_state_to_decision_ns,
        before.productive.last_state_to_decision_ns
    );

    let observation = harness
        .apply_public_update(engine, contract_id, BASE_CUT_NS + 10_000_000)
        .expect("real source update");
    assert!(observation.actionable_age_ns > before.productive.actionable_age_ns);
    assert_ne!(
        observation.calculation_digest,
        before.productive.last_calculation_digest
    );
    let after_update = harness.snapshot(engine).unwrap();
    assert_eq!(after_update.health.transport, TransportHealth::Degraded);
    assert_eq!(after_update.heartbeat_count, 1);
    assert_eq!(after_update.productive.calculations, 2);
    assert_eq!(
        after_update.productive.actionable_age_ns,
        observation.actionable_age_ns
    );
    assert_eq!(
        after_update.productive.last_state_to_decision_ns,
        observation.state_to_decision_ns
    );
}
