use std::{fs, path::Path};

use kalshi_hype_dual_momentum_bot::evidence_manifest::{EvidenceManifest, EvidenceManifestError};

#[test]
fn phase0_example_evidence_manifest_is_schema_valid_and_round_trips() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("build_evidence/phase0/example_evidence_manifest.json");
    let bytes = fs::read(path).expect("example manifest must exist");
    let manifest: EvidenceManifest =
        serde_json::from_slice(&bytes).expect("example manifest must deserialize");
    manifest.validate().expect("example manifest must validate");
    let encoded = serde_json::to_vec(&manifest).expect("manifest must serialize");
    let decoded: EvidenceManifest =
        serde_json::from_slice(&encoded).expect("serialized manifest must deserialize");
    assert_eq!(manifest, decoded);
}

#[test]
fn malformed_configuration_hash_is_rejected() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("build_evidence/phase0/example_evidence_manifest.json");
    let mut manifest: EvidenceManifest = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    manifest.configuration_sha256 = "not-a-sha256".into();
    assert_eq!(
        manifest.validate(),
        Err(EvidenceManifestError::InvalidSha256("configuration_sha256"))
    );
}
