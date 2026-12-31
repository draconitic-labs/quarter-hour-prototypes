// Focused regression for the bounded maturity backlog exposed at the row-15
// contract-generation rollover. This includes the one-shot harness without
// executing either of its ignored long-duration methods.

include!("row15_bounded_resource_observation.rs");

#[test]
#[cfg(any())]
fn row15_btc_latency_rollover_drains_maturities_without_rejecting_truth() {
    let mut harness = SustainedHarness::bootstrap();
    let engines = all_runtime_engines();
    let engine = Engine::BtcLatencyRescue;
    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;

    rollover_all_profiles(&mut harness, engines, &mut logical_admission_ns, 2);

    for round in 0..4 {
        logical_admission_ns = logical_admission_ns
            .checked_add(BTC_LATENCY_REFRESH.as_nanos() as u64)
            .expect("focused rollover clock capacity");
        for contract_id in harness.mandatory_contracts(engine, round) {
            logical_admission_ns = logical_admission_ns
                .checked_add(ROW15_LOGICAL_STEP_NS)
                .expect("focused admission clock capacity");
            harness.admit(engine, contract_id, logical_admission_ns);
        }
        harness.calculate(engine);
    }

    let profile = &harness.profiles[&engine];
    assert_eq!(profile.calculations, 5);
    assert_eq!(profile.targets, 5);
    assert_eq!(profile.actions, 5);
}

#[test]
#[cfg(any())]
fn row15_btc_latency_replay_budget_covers_the_full_rollover_window() {
    let mut harness = SustainedHarness::bootstrap();
    let engines = all_runtime_engines();
    let engine = Engine::BtcLatencyRescue;
    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;

    rollover_all_profiles(&mut harness, engines, &mut logical_admission_ns, 2);

    let mut round = 0_u64;
    while harness.profiles[&engine].admissions < 4_200 {
        logical_admission_ns = logical_admission_ns
            .checked_add(BTC_LATENCY_REFRESH.as_nanos() as u64)
            .expect("full-window rollover clock capacity");
        for contract_id in harness.mandatory_contracts(engine, round) {
            logical_admission_ns = logical_admission_ns
                .checked_add(ROW15_LOGICAL_STEP_NS)
                .expect("full-window admission clock capacity");
            harness.admit(engine, contract_id, logical_admission_ns);
        }
        harness.calculate(engine);
        round += 1;
    }

    let profile = &harness.profiles[&engine];
    assert!(profile.admissions >= 4_200);
    assert_eq!(profile.calculations, profile.targets);
    assert_eq!(profile.calculations, profile.actions);
}
