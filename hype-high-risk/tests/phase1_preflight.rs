use kalshi_hype_dual_momentum_bot::preflight::{
    PreflightFailure, PreflightOutcome, RuntimePreflight,
};

fn passing() -> RuntimePreflight {
    RuntimePreflight {
        exact_market_identity: true,
        exact_rule_bound: true,
        synchronized_executable_book: true,
        price_convention_verified: true,
        fee_schedule_current: true,
        quantity_grid_verified: true,
        authoritative_account_truth: true,
        rate_state_healthy: true,
        credentials_present: true,
        model_hashes_match: true,
        recorder_writable: true,
        kill_path_clear: true,
        external_operator_inputs_present: true,
    }
}

type PreflightMutation = fn(&mut RuntimePreflight);

#[test]
fn every_preflight_prerequisite_blocks_with_one_precise_reason() {
    let cases: Vec<(PreflightMutation, PreflightFailure)> = vec![
        (
            |p| p.exact_market_identity = false,
            PreflightFailure::MarketIdentityUnresolved,
        ),
        (
            |p| p.exact_rule_bound = false,
            PreflightFailure::RuleUnresolved,
        ),
        (
            |p| p.synchronized_executable_book = false,
            PreflightFailure::ExecutableBookUnsynchronized,
        ),
        (
            |p| p.price_convention_verified = false,
            PreflightFailure::PriceConventionUnverified,
        ),
        (
            |p| p.fee_schedule_current = false,
            PreflightFailure::FeeScheduleStale,
        ),
        (
            |p| p.quantity_grid_verified = false,
            PreflightFailure::QuantityGridUnverified,
        ),
        (
            |p| p.authoritative_account_truth = false,
            PreflightFailure::AccountTruthUnknown,
        ),
        (
            |p| p.rate_state_healthy = false,
            PreflightFailure::RateStateUnhealthy,
        ),
        (
            |p| p.credentials_present = false,
            PreflightFailure::CredentialsAbsent,
        ),
        (
            |p| p.model_hashes_match = false,
            PreflightFailure::ModelHashMismatch,
        ),
        (
            |p| p.recorder_writable = false,
            PreflightFailure::RecorderUnavailable,
        ),
        (
            |p| p.kill_path_clear = false,
            PreflightFailure::KillPathAsserted,
        ),
        (
            |p| p.external_operator_inputs_present = false,
            PreflightFailure::ExternalOperatorInputsAbsent,
        ),
    ];
    for (mutate, expected) in cases {
        let mut fixture = passing();
        mutate(&mut fixture);
        assert_eq!(fixture.evaluate(), PreflightOutcome::Blocked(expected));
        assert!(!expected.reason().is_empty());
    }
    assert_eq!(passing().evaluate(), PreflightOutcome::Ready);
}

#[test]
fn multiple_failures_return_only_the_first_in_stable_order() {
    let mut fixture = passing();
    fixture.recorder_writable = false;
    fixture.exact_market_identity = false;
    fixture.credentials_present = false;
    assert_eq!(
        fixture.evaluate(),
        PreflightOutcome::Blocked(PreflightFailure::MarketIdentityUnresolved)
    );
}
