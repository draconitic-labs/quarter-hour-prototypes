// Focused, one-execution guard for the rollover defect exposed by row 15.

include!("row15_bounded_resource_observation.rs");

#[test]
fn row15_all_profiles_commit_reset_then_rewarm() {
    let mut harness = SustainedHarness::bootstrap();
    let engines = all_runtime_engines();
    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;

    rollover_all_profiles(&mut harness, engines, &mut logical_admission_ns, 2);

    for (engine, profile) in &harness.profiles {
        assert_eq!(profile.calculations, 1, "{engine:?} did not rewarm");
        assert_eq!(profile.targets, 1, "{engine:?} published no target");
        assert_eq!(profile.actions, 1, "{engine:?} selected no action");
    }
}
