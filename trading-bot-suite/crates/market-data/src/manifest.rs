use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use bot_domain::Asset;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::contracts::{BenchmarkRole, SOURCE_CONTRACTS, contracts_for_asset, validate_catalog};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SourceCatalogManifest {
    pub schema_version: u32,
    pub authority_preimplementation_sha256: String,
    pub catalog_source: String,
    pub expected_contract_count: usize,
    pub limits: CatalogLimits,
    pub environments: BTreeMap<String, EnvironmentPin>,
    pub documents: BTreeMap<String, DocumentPin>,
    pub assets: BTreeMap<String, AssetPin>,
    pub ownership: OwnershipPin,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CatalogLimits {
    pub logical_venues_per_asset: usize,
    pub delivery_lanes_per_venue: usize,
    pub levels_per_side_per_source: usize,
    pub consolidated_levels_per_side: usize,
    pub spacing_knots: usize,
    pub private_identity_history: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EnvironmentPin {
    pub rest_base: String,
    pub websocket_base: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DocumentPin {
    pub url: String,
    pub version: String,
    pub version_date: String,
    pub sha256: String,
}

impl DocumentPin {
    #[must_use]
    pub fn accepts(&self, bytes: &[u8]) -> bool {
        hex_digest(bytes) == self.sha256
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AssetPin {
    pub profile: String,
    pub methodology_document: String,
    pub constituent_document: String,
    pub contract_ids: Vec<String>,
    pub constituent_publishers: Vec<String>,
    pub causal_nonconstituent_publishers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct OwnershipPin {
    pub public_snapshots: String,
    pub ordered_market_events: String,
    pub private_truth: String,
    pub optional_absence: String,
    pub mandatory_absence: String,
    pub raw_recording: String,
}

impl SourceCatalogManifest {
    pub fn parse(source: &str) -> Result<Self, ManifestError> {
        let manifest: Self = toml::from_str(source)?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<(), ManifestError> {
        validate_catalog().map_err(|error| ManifestError::Catalog(error.to_string()))?;
        if self.schema_version != 2
            || self.expected_contract_count != SOURCE_CONTRACTS.len()
            || self.catalog_source != "crates/market-data/src/contracts.rs"
            || !valid_sha256(&self.authority_preimplementation_sha256)
        {
            return Err(ManifestError::Header);
        }
        if self.limits
            != (CatalogLimits {
                logical_venues_per_asset: 8,
                delivery_lanes_per_venue: 2,
                levels_per_side_per_source: 256,
                consolidated_levels_per_side: 512,
                spacing_knots: 256,
                private_identity_history: 64,
            })
        {
            return Err(ManifestError::Limits);
        }
        self.validate_environments()?;
        self.validate_documents()?;
        let mut all_ids = BTreeSet::new();
        self.validate_asset("btc", Asset::Btc, &mut all_ids)?;
        self.validate_asset("doge", Asset::Doge, &mut all_ids)?;
        self.validate_asset("sol", Asset::Sol, &mut all_ids)?;
        if self.assets.len() != 3 || all_ids.len() != SOURCE_CONTRACTS.len() {
            return Err(ManifestError::AssetMap("all".to_owned()));
        }
        if self.ownership.public_snapshots != "bounded_latest_value"
            || self.ownership.ordered_market_events != "bounded_ordered_queue_with_gap_recovery"
            || self.ownership.private_truth
                != "lossless_ordered_queue_off_and_reconcile_on_overflow"
            || self.ownership.optional_absence != "causal_half_life_decay"
            || self.ownership.mandatory_absence != "invalidate_new_exposure_keep_reduction_live"
            || self.ownership.raw_recording != "retired"
        {
            return Err(ManifestError::Ownership);
        }
        Ok(())
    }

    fn validate_environments(&self) -> Result<(), ManifestError> {
        let expected = [
            (
                "production",
                "https://external-api.kalshi.com/trade-api/v2",
                "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
            ),
            (
                "demo",
                "https://external-api.demo.kalshi.co/trade-api/v2",
                "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
            ),
        ];
        if self.environments.len() != expected.len() {
            return Err(ManifestError::Environment);
        }
        for (name, rest, websocket) in expected {
            let Some(environment) = self.environments.get(name) else {
                return Err(ManifestError::Environment);
            };
            if environment.rest_base != rest || environment.websocket_base != websocket {
                return Err(ManifestError::Environment);
            }
        }
        Ok(())
    }

    fn validate_documents(&self) -> Result<(), ManifestError> {
        let expected = [
            (
                "cme_constituents",
                "13.6",
                "ff036a28478f6972d1bcf7c733136145f6ecd18d8d2917d66016b3559cc5aff3",
            ),
            (
                "cme_rti",
                "16.8",
                "bce46ce0be91b85c733c17aca0442d7f4b5b5a97aa68510676698d36597ea8cf",
            ),
            (
                "cf_constituents",
                "9.7",
                "c4013dc43f40a090e5e343911c1751e8a2226750a36cd4b34dbfd1cd48d8eb5d",
            ),
            (
                "cf_spot",
                "15.5",
                "fdc4d0a5d8ad4e65450ef1cd8523beebdb0e5237a0875238268e009bf4ee21ea",
            ),
        ];
        if self.documents.len() != expected.len() {
            return Err(ManifestError::Document("count".to_owned()));
        }
        for (name, version, digest) in expected {
            let Some(document) = self.documents.get(name) else {
                return Err(ManifestError::Document(name.to_owned()));
            };
            if document.version != version
                || document.sha256 != digest
                || !document.url.starts_with("https://docs.cfbenchmarks.com/")
                || document.version_date.is_empty()
                || !valid_sha256(&document.sha256)
            {
                return Err(ManifestError::Document(name.to_owned()));
            }
        }
        Ok(())
    }

    fn validate_asset(
        &self,
        key: &str,
        asset: Asset,
        all_ids: &mut BTreeSet<String>,
    ) -> Result<(), ManifestError> {
        let Some(asset_pin) = self.assets.get(key) else {
            return Err(ManifestError::AssetMap(key.to_owned()));
        };
        if !self.documents.contains_key(&asset_pin.methodology_document)
            || !self.documents.contains_key(&asset_pin.constituent_document)
            || asset_pin.profile.is_empty()
        {
            return Err(ManifestError::AssetMap(key.to_owned()));
        }
        let expected_ids: Vec<_> = contracts_for_asset(asset)
            .map(|contract| contract.id.to_owned())
            .collect();
        if asset_pin.contract_ids != expected_ids {
            return Err(ManifestError::AssetMap(key.to_owned()));
        }
        for id in &asset_pin.contract_ids {
            if !all_ids.insert(id.clone()) {
                return Err(ManifestError::AssetMap(key.to_owned()));
            }
        }
        let expected_constituents: BTreeSet<_> = contracts_for_asset(asset)
            .filter(|contract| contract.benchmark_role == BenchmarkRole::Constituent)
            .map(|contract| contract.logical_publisher.to_owned())
            .collect();
        let actual_constituents: BTreeSet<_> =
            asset_pin.constituent_publishers.iter().cloned().collect();
        if expected_constituents != actual_constituents
            || actual_constituents.iter().any(|publisher| {
                asset_pin
                    .causal_nonconstituent_publishers
                    .contains(publisher)
            })
        {
            return Err(ManifestError::AssetMap(key.to_owned()));
        }
        Ok(())
    }
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn hex_digest(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut encoded, "{byte:02x}").expect("writing to String cannot fail");
    }
    encoded
}

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("source catalog TOML is invalid: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("compiled source catalog is invalid: {0}")]
    Catalog(String),
    #[error("source catalog header does not bind the expected schema/count/source/authority")]
    Header,
    #[error("source catalog limits differ from the frozen bounds")]
    Limits,
    #[error("Kalshi environment endpoints differ from the supported dedicated endpoints")]
    Environment,
    #[error("methodology document pin is invalid: {0}")]
    Document(String),
    #[error("asset contract or constituent map is invalid: {0}")]
    AssetMap(String),
    #[error("source ownership policy differs from the frozen contract")]
    Ownership,
}
