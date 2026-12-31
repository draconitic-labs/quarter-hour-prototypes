use std::collections::HashMap;

use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::Value;

use crate::domain::{NormalizedEvent, NormalizedEventKind, RawSourceEvent};

#[async_trait]
pub trait Normalizer: Send + Sync {
    async fn normalize(&self, raw: RawSourceEvent) -> Result<Vec<NormalizedEvent>>;
}

/// Registry keyed by the configuration's `normalization_profile`. Each profile
/// is deliberately explicit. Replace `OpaqueJsonNormalizer` with
/// provider-specific schemas rather than teach one permissive parser to guess.
pub struct NormalizerRegistry {
    profiles: HashMap<String, Box<dyn Normalizer>>,
}

impl Default for NormalizerRegistry {
    fn default() -> Self {
        let mut profiles: HashMap<String, Box<dyn Normalizer>> = HashMap::new();
        profiles.insert("opaque_json".into(), Box::new(OpaqueJsonNormalizer));
        Self { profiles }
    }
}

impl NormalizerRegistry {
    pub fn register(&mut self, profile: impl Into<String>, normalizer: Box<dyn Normalizer>) {
        self.profiles.insert(profile.into(), normalizer);
    }

    pub async fn normalize(
        &self,
        profile: &str,
        raw: RawSourceEvent,
    ) -> Result<Vec<NormalizedEvent>> {
        if let Some(value) = raw.payload.get("__normalized_event_kind") {
            let kind: NormalizedEventKind = serde_json::from_value(value.clone())
                .context("invalid canonical normalized event kind")?;
            return Ok(vec![NormalizedEvent {
                metadata: raw.metadata,
                kind,
            }]);
        }
        self.profiles
            .get(profile)
            .with_context(|| format!("normalization profile {profile} is not registered"))?
            .normalize(raw)
            .await
    }
}

pub struct OpaqueJsonNormalizer;

#[async_trait]
impl Normalizer for OpaqueJsonNormalizer {
    async fn normalize(&self, raw: RawSourceEvent) -> Result<Vec<NormalizedEvent>> {
        Ok(vec![NormalizedEvent {
            metadata: raw.metadata,
            kind: NormalizedEventKind::OpaqueJson(raw.payload),
        }])
    }
}

/// Helper for profile implementations that need to navigate a configured JSON
/// path without silently accepting a missing field.
pub fn required_json_path<'a>(value: &'a Value, path: &str) -> Result<&'a Value> {
    let mut cursor = value;
    for component in path.trim_matches('/').split('/') {
        cursor = cursor
            .get(component)
            .with_context(|| format!("missing required JSON path {path}"))?;
    }
    Ok(cursor)
}
