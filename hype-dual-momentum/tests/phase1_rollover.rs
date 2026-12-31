mod common {
    pub mod phase1;
}

use chrono::Duration;
use kalshi_hype_dual_momentum_bot::{
    contract_registry::{
        ActivationError, ActivationOutcome, DiscoverySnapshot, GenerationRuntimeStore,
    },
    settlement::{settlement_outcome, SettlementOutcome},
};

use common::phase1::{contract, decimal, event, market, series, time};

#[test]
fn two_successive_generations_close_settle_and_roll_without_state_crossing() {
    let first = contract(0);
    let second = contract(1);
    let discovery = DiscoverySnapshot {
        observed_at: time("2026-08-12T18:07:30Z"),
        series: vec![series()],
        events: vec![event(&first), event(&second)],
        markets: vec![market(first.clone()), market(second.clone())],
    };
    let generations = discovery.bind_current_and_next("KXHYPE15M").unwrap();
    let mut store = GenerationRuntimeStore::default();
    assert_eq!(
        store.activate(generations.current.clone()).unwrap(),
        ActivationOutcome::Initialized
    );
    let active = store.active.as_mut().unwrap();
    active.book_generation = Some(first.generation_id.clone());
    active.target_generation = Some(first.generation_id.clone());
    active.account.signed_position = Some(decimal("-4"));
    active.account.authoritative = true;
    active.account.open_order_ids.push("first-order".into());
    active.account.fill_ids.push("first-fill".into());
    for sample_number in 1..=60 {
        let timestamp =
            first.lifecycle.close_time - Duration::seconds(i64::from(60 - sample_number));
        active
            .accumulator
            .apply_timestamped_sample(timestamp, decimal("42.20"))
            .unwrap();
    }
    assert_eq!(active.accumulator.observed_samples, 60);
    assert_eq!(
        settlement_outcome(
            first.opening_reference.value(),
            active.accumulator.observed_sum / decimal("60"),
            first.comparison,
            first.tie_semantics,
            &first.rounding,
        )
        .unwrap(),
        SettlementOutcome::Yes
    );

    assert_eq!(
        store.activate(generations.current.clone()).unwrap(),
        ActivationOutcome::Unchanged
    );
    let still_active = store.active.as_ref().unwrap();
    assert_eq!(still_active.accumulator.observed_samples, 60);
    assert_eq!(still_active.account.fill_ids, ["first-fill"]);
    let mut conflicting = generations.current.clone();
    conflicting.rule =
        kalshi_hype_dual_momentum_bot::contract_registry::RuleIdentity::from_exact_text(
            "conflicting rule in same generation",
            "conflict",
        );
    assert!(matches!(
        store.activate(conflicting),
        Err(ActivationError::GenerationMetadataConflict { .. })
    ));

    assert!(matches!(
        store.activate(generations.next.clone()).unwrap(),
        ActivationOutcome::RolledOver { .. }
    ));
    let next = store.active.as_ref().unwrap();
    assert_eq!(next.contract.generation_id, second.generation_id);
    assert!(next.book_generation.is_none());
    assert!(next.target_generation.is_none());
    assert_eq!(next.accumulator.observed_samples, 0);
    assert_eq!(next.account.signed_position, None);
    assert!(!next.account.authoritative);
    assert!(next.account.open_order_ids.is_empty());
    assert!(next.account.fill_ids.is_empty());

    let predecessor = store
        .predecessor_account_truth
        .get(&first.generation_id)
        .expect("predecessor truth retained until reconciliation");
    assert_eq!(predecessor.market_ticker, first.market_ticker);
    assert_eq!(predecessor.signed_position, Some(decimal("-4")));
    assert!(predecessor.authoritative);
    assert_eq!(predecessor.open_order_ids, ["first-order"]);
    assert_eq!(predecessor.fill_ids, ["first-fill"]);
    assert!(!predecessor.reconciled);

    let reconciled = store
        .reconcile_predecessor(&first.generation_id)
        .expect("explicit reconciliation removes predecessor truth");
    assert!(reconciled.reconciled);
    assert!(!store
        .predecessor_account_truth
        .contains_key(&first.generation_id));
}
