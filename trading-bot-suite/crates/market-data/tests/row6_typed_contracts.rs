use std::collections::BTreeSet;

use bot_domain::Asset;
use market_data::{
    AdmissionError, AdmissionOutcome, BasisObservation, BenchmarkRole, BookAdmission, BookEnvelope,
    BoundedBook, CausalClocks, MethodologyFaithfulPublicReconstruction, ReconstructionError,
    SOURCE_CONTRACTS, SourceCatalogManifest, SourceEnvelope, SourceOwner, UnderlyingLevel,
    contract_by_id, contracts_for_asset, payload_digest, reconstruct_basis, validate_catalog,
};

fn clocks(retrieval_ms: u64, admission_ms: u64) -> CausalClocks {
    CausalClocks {
        source_event_ms: Some(10),
        source_publication_ms: Some(11),
        local_receive_ns: retrieval_ms.saturating_sub(1) * 1_000_000,
        local_retrieval_ns: retrieval_ms * 1_000_000,
        local_admission_ns: admission_ms * 1_000_000,
    }
}

fn book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BoundedBook {
    BoundedBook::new(
        bids.iter()
            .map(|(price, size)| UnderlyingLevel::from_f64(*price, *size).unwrap())
            .collect(),
        asks.iter()
            .map(|(price, size)| UnderlyingLevel::from_f64(*price, *size).unwrap())
            .collect(),
    )
    .unwrap()
}

fn envelope(
    contract_id: &'static str,
    generation: u64,
    sequence: u64,
    book: BoundedBook,
    causal_clocks: CausalClocks,
    digest_tag: &str,
    snapshot: bool,
) -> BookEnvelope {
    BookEnvelope {
        contract_id,
        connection_generation: generation,
        sequence,
        clocks: causal_clocks,
        payload_digest: payload_digest(digest_tag.as_bytes()),
        book,
        snapshot,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    }
}

#[test]
fn row6_catalog_has_exact_eighty_typed_contracts_and_engine_maps() {
    validate_catalog().unwrap();
    assert_eq!(SOURCE_CONTRACTS.len(), 80);
    assert_eq!(contracts_for_asset(Asset::Btc).count(), 39);
    assert_eq!(contracts_for_asset(Asset::Doge).count(), 16);
    assert_eq!(contracts_for_asset(Asset::Sol).count(), 25);

    for contract in contracts_for_asset(Asset::Btc) {
        assert_eq!(contract.consumers.len(), 7, "{}", contract.id);
    }
    let logical_constituents = |asset| {
        contracts_for_asset(asset)
            .filter(|contract| contract.benchmark_role == BenchmarkRole::Constituent)
            .map(|contract| contract.logical_publisher)
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(logical_constituents(Asset::Btc).len(), 7);
    assert_eq!(logical_constituents(Asset::Doge).len(), 5);
    assert_eq!(logical_constituents(Asset::Sol).len(), 6);
    assert_eq!(
        contract_by_id("B26").unwrap().benchmark_role,
        BenchmarkRole::CausalOnly
    );
    assert_eq!(
        contract_by_id("SL17").unwrap().benchmark_role,
        BenchmarkRole::CausalOnly
    );
}

#[test]
fn row6_admission_retains_first_clocks_and_requires_new_snapshot_after_gap() {
    let mut owner = SourceOwner::new("B19").unwrap();
    let first = SourceEnvelope {
        contract_id: "B19",
        instrument_id: "BTC-USD".to_owned(),
        schema_version: 1,
        connection_generation: 1,
        sequence: 1,
        clocks: clocks(4, 6),
        payload_digest: payload_digest(b"book-v1"),
        payload: "book-v1",
        snapshot: true,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    };
    assert!(matches!(
        owner.admit(first.clone()).unwrap(),
        AdmissionOutcome::Accepted(_)
    ));
    let mut duplicate = first;
    duplicate.clocks = clocks(8_000, 8_001);
    let AdmissionOutcome::Duplicate(retained) = owner.admit(duplicate).unwrap() else {
        panic!("expected exact duplicate")
    };
    assert_eq!(retained.first_clocks.local_retrieval_ns, 4_000_000);
    assert!((owner.availability(5_004_000_000).reliability - 0.5).abs() < 1e-12);

    let mut malformed = SourceEnvelope {
        contract_id: "B19",
        instrument_id: "BTC-USD".to_owned(),
        schema_version: 1,
        connection_generation: 1,
        sequence: 2,
        clocks: clocks(7, 8),
        payload_digest: payload_digest(b"bad"),
        payload: "bad",
        snapshot: false,
        gap: false,
        parse_valid: false,
        checksum_valid: true,
    };
    assert_eq!(
        owner.admit(malformed.clone()),
        Err(AdmissionError::InvalidPayload)
    );
    assert_eq!(owner.latest().unwrap().sequence, 1);

    malformed.parse_valid = true;
    malformed.gap = true;
    assert_eq!(owner.admit(malformed), Err(AdmissionError::SequenceGap));
    assert!(owner.latest().is_none());

    let reconnect = SourceEnvelope {
        contract_id: "B19",
        instrument_id: "BTC-USD".to_owned(),
        schema_version: 1,
        connection_generation: 2,
        sequence: 1,
        clocks: clocks(10, 11),
        payload_digest: payload_digest(b"book-v2"),
        payload: "book-v2",
        snapshot: true,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    };
    let mut non_snapshot = reconnect.clone();
    non_snapshot.snapshot = false;
    assert_eq!(
        owner.admit(non_snapshot),
        Err(AdmissionError::SnapshotRequired)
    );
    assert!(matches!(
        owner.admit(reconnect).unwrap(),
        AdmissionOutcome::Accepted(_)
    ));
    assert_eq!(owner.active_generation(), Some(2));
}

#[test]
fn row6_m2_global_cap_and_duplicate_lane_do_not_double_contribute_or_refresh_age() {
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    for index in 0..50 {
        bids.push((99.99 - f64::from(index) * 0.01, 1.0));
        asks.push((100.01 + f64::from(index) * 0.01, 1.0));
    }
    asks[49].1 = 100.0;
    let venue_book = book(&bids, &asks);
    let mut reconstruction = MethodologyFaithfulPublicReconstruction::new(Asset::Btc);
    assert_eq!(
        reconstruction
            .admit(envelope(
                "B19",
                1,
                1,
                venue_book.clone(),
                clocks(1_004, 1_006),
                "same-logical-version",
                true,
            ))
            .unwrap(),
        BookAdmission::Accepted
    );
    assert_eq!(
        reconstruction
            .admit(envelope(
                "B20",
                1,
                1,
                venue_book,
                clocks(8_000, 8_001),
                "same-logical-version",
                true,
            ))
            .unwrap(),
        BookAdmission::Duplicate
    );
    let result = reconstruction.calculate(11_003_000_000).unwrap();
    assert_eq!(result.contributors, vec!["coinbase-btcusd"]);
    assert!((result.dynamic_cap - 1.0).abs() < 1e-12);
    assert_eq!(
        result.methodology_name,
        "MethodologyFaithfulPublicReconstruction"
    );
    assert!(matches!(
        reconstruction.calculate(11_005_000_000),
        Err(ReconstructionError::NoEligibleVenue)
    ));
}

#[test]
fn row6_m3_uncrossing_is_global_and_deterministic() {
    let mut reconstruction = MethodologyFaithfulPublicReconstruction::new(Asset::Btc);
    reconstruction
        .admit(envelope(
            "B19",
            1,
            1,
            book(&[(101.0, 2.0), (100.0, 1.0)], &[(102.0, 2.0)]),
            clocks(1, 2),
            "coinbase-cross-fixture",
            true,
        ))
        .unwrap();
    reconstruction
        .admit(envelope(
            "B23",
            1,
            1,
            book(&[(99.0, 1.0)], &[(100.0, 1.0)]),
            clocks(1, 2),
            "gemini-cross-fixture",
            true,
        ))
        .unwrap();
    let result = reconstruction.calculate(3_000_000).unwrap();
    let bids: Vec<_> = result
        .bids
        .iter()
        .map(|level| (level.price, level.quantity))
        .collect();
    let asks: Vec<_> = result
        .asks
        .iter()
        .map(|level| (level.price, level.quantity))
        .collect();
    assert_eq!(bids[0], (101.0, 1.0));
    assert!(bids.contains(&(100.0, 1.0)));
    assert_eq!(asks, vec![(102.0, 2.0)]);
}

#[test]
fn row6_ped_exclusion_and_half_threshold_reentry_are_stateful() {
    let mut reconstruction = MethodologyFaithfulPublicReconstruction::new(Asset::Btc);
    for (id, midpoint, tag) in [
        ("B19", 100.0, "one"),
        ("B23", 100.1, "two"),
        ("B24", 106.0, "three"),
    ] {
        reconstruction
            .admit(envelope(
                id,
                1,
                1,
                book(&[(midpoint - 0.01, 10.0)], &[(midpoint + 0.01, 10.0)]),
                clocks(1, 2),
                tag,
                true,
            ))
            .unwrap();
    }
    let excluded = reconstruction.calculate(3_000_000).unwrap();
    assert!(excluded.excluded_ped.contains(&"kraken-btcusd".to_owned()));
    assert_eq!(excluded.contributors.len(), 2);

    reconstruction
        .admit(envelope(
            "B24",
            1,
            2,
            book(&[(101.99, 10.0)], &[(102.01, 10.0)]),
            clocks(4, 5),
            "three-reentered",
            false,
        ))
        .unwrap();
    let reentered = reconstruction.calculate(6_000_000).unwrap();
    assert!(!reentered.excluded_ped.contains(&"kraken-btcusd".to_owned()));
    assert_eq!(reentered.contributors.len(), 3);
}

#[test]
fn row6_usdt_conversion_is_typed_and_fails_closed_without_fresh_basis() {
    assert!(matches!(
        reconstruct_basis(1_000_000_000, 3_000, &[]),
        Err(ReconstructionError::MissingBasis)
    ));
    let observations = vec![
        BasisObservation {
            source_id: "kraken-usdtusd".to_owned(),
            clocks: clocks(100, 101),
            bid_usd_per_unit: 0.9989,
            ask_usd_per_unit: 0.9991,
            confidence_usd: 0.0,
            depth_units: 100_000.0,
        },
        BasisObservation {
            source_id: "pyth-usdtusd".to_owned(),
            clocks: clocks(100, 101),
            bid_usd_per_unit: 0.9990,
            ask_usd_per_unit: 0.9990,
            confidence_usd: 0.0001,
            depth_units: 1.0,
        },
    ];
    let basis = reconstruct_basis(102_000_000, 3_000, &observations).unwrap();
    let (usd, lower, upper) = basis.convert_to_usd(100_000.0).unwrap();
    assert!(usd > 99_880.0 && usd < 99_920.0);
    assert!(lower <= usd && usd <= upper);
    assert_eq!(basis.contributors, 2);
    assert!(matches!(
        reconstruct_basis(3_102_000_001, 3_000, &observations),
        Err(ReconstructionError::MissingBasis)
    ));
}

#[test]
fn row6_runtime_manifest_pins_catalog_documents_membership_and_endpoints() {
    let manifest =
        SourceCatalogManifest::parse(include_str!("../../../config/source-catalog.toml")).unwrap();
    assert_eq!(manifest.expected_contract_count, 80);
    assert_eq!(manifest.assets["btc"].contract_ids.len(), 39);
    assert_eq!(manifest.assets["doge"].contract_ids.len(), 16);
    assert_eq!(manifest.assets["sol"].contract_ids.len(), 25);
    assert_eq!(manifest.documents["cme_rti"].version, "16.8");
    assert_eq!(manifest.documents["cf_spot"].version, "15.5");
    assert_eq!(
        manifest.environments["production"].websocket_base,
        "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    );
    assert!(
        manifest.assets["btc"]
            .contract_ids
            .contains(&"B38".to_owned())
    );
    assert!(
        manifest.assets["btc"]
            .contract_ids
            .contains(&"B39".to_owned())
    );
    assert!(!manifest.documents["cme_rti"].accepts(b"changed document"));
}

#[test]
fn row6_availability_rejects_pre_admission_and_exact_submillisecond_expiry() {
    let mut owner = SourceOwner::new("B19").unwrap();
    owner
        .admit(SourceEnvelope {
            contract_id: "B19",
            instrument_id: "BTC-USD".to_owned(),
            schema_version: 1,
            connection_generation: 1,
            sequence: 1,
            clocks: CausalClocks {
                source_event_ms: Some(1),
                source_publication_ms: Some(1),
                local_receive_ns: 1_000_000,
                local_retrieval_ns: 1_004_000,
                local_admission_ns: 1_006_000,
            },
            payload_digest: payload_digest(b"precise-age"),
            payload: "precise-age",
            snapshot: true,
            gap: false,
            parse_valid: true,
            checksum_valid: true,
        })
        .unwrap();
    assert!(!owner.availability(1_005_999).eligible);
    assert!(owner.availability(10_001_004_000).eligible);
    assert!(!owner.availability(10_001_004_001).eligible);
}
