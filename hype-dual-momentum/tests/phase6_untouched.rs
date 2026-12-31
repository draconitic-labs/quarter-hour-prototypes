use kalshi_hype_dual_momentum_bot::turn_engine::{
    evaluate_untouched_test_once, AcceptanceRule, CalibrationArtifact, OfflineDataset,
    TurnDirection,
};
use rust_decimal::Decimal;

fn d(value: &str) -> Decimal {
    value.parse().expect("fixture decimal")
}

#[test]
#[ignore = "single preregistered invocation only; run explicitly at the Phase 6 exit gate"]
fn publish_complete_untouched_test_report_once() {
    let root = env!("CARGO_MANIFEST_DIR");
    let dataset: OfflineDataset = serde_json::from_slice(
        &std::fs::read(format!("{root}/build_evidence/phase6/offline_dataset.json")).unwrap(),
    )
    .unwrap();
    let artifact: CalibrationArtifact = serde_json::from_slice(
        &std::fs::read(format!(
            "{root}/build_evidence/phase6/calibration_artifact.json"
        ))
        .unwrap(),
    )
    .unwrap();
    let report = evaluate_untouched_test_once(
        &dataset,
        &artifact,
        &AcceptanceRule {
            net_capture_ratio_minimum: d("0.50"),
            turn_recall_minimum: d("0.6666666666666666666666666667"),
            false_calls_maximum: 1,
            mean_causal_delay_ns_maximum: 1_500_000_000,
        },
    )
    .unwrap();
    assert_eq!(report.test_market_ids, vec!["TEST-C"]);
    assert_eq!(report.every_eligible_turn.len(), 3);
    assert_eq!(
        report
            .every_eligible_turn
            .iter()
            .map(|turn| turn.event_id.as_str())
            .collect::<Vec<_>>(),
        vec!["test-c1", "test-c2", "test-c3"]
    );
    assert_eq!(
        report.every_eligible_turn[0].called_direction,
        Some(TurnDirection::Up)
    );
    assert_eq!(
        report.every_eligible_turn[1].called_direction,
        Some(TurnDirection::Down)
    );
    assert_eq!(report.every_eligible_turn[2].called_direction, None);
    assert_eq!(report.oracle_net_positive_value, d("0.27"));
    assert_eq!(report.matched_net_value, d("0.15"));
    assert_eq!(
        report.net_capture_ratio,
        d("0.5555555555555555555555555556")
    );
    assert_eq!(report.turn_recall, d("0.6666666666666666666666666667"));
    assert_eq!(report.false_calls, 1);
    assert_eq!(report.false_call_loss, d("0.02"));
    assert_eq!(report.mean_causal_delay_ns, 1_100_000_000);
    assert!(report.accepted);
    assert_eq!(
        report.decision,
        "promote_preregistered_transparent_baseline"
    );
    assert_eq!(report.report_sha256.len(), 64);
    if std::env::var_os("PHASE6_PRINT_UNTOUCHED").is_some() {
        println!("{}", serde_json::to_string_pretty(&report).unwrap());
    }
}
