use sha2::{Digest, Sha256};

use crate::preflight::ManifestVerification;

/// Stable identity of the reviewed runtime manifests that define the causal
/// data source. Capture, replay, shadow, and live share this construction.
pub(crate) fn source_manifest_id(manifests: &[ManifestVerification]) -> String {
    let mut material = String::new();
    for manifest in manifests {
        material.push_str(&manifest.role);
        material.push(':');
        material.push_str(&manifest.sha256);
        material.push('\n');
    }
    format!("source-manifest-{:x}", Sha256::digest(material))
}
