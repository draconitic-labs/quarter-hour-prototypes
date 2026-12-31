use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::allocation::{AllocationMode, AllocationSettings, QuantityRounding};
use crate::fixed::{DecimalError, MoneyMicros, PercentMicros};
use crate::market::Asset;

const IMPLEMENTED_SOURCE_IDS: [&str; 11] = [
    "coinbase-spot",
    "kraken-spot",
    "kalshi-active-market",
    "kalshi-private-account",
    "settlement-reference-state",
    "solana-mainnet-rpc",
    "solana-leader-state",
    "solana-fee-conflict-state",
    "solana-clmm-route",
    "solana-dlmm-route",
    "route-quotes",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    Production,
    Demo,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FreshnessConfig {
    pub market_ms: u64,
    pub private_ms: u64,
    pub spot_ms: u64,
    pub reference_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HorizonConfig {
    pub fast_ms: u64,
    pub slow_ms: u64,
    pub entry_stop_before_close_ms: u64,
    pub stale_decision_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    pub max_bytes: u64,
    pub retained_rotations: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotProfile {
    pub schema_version: u32,
    pub stable_id: String,
    pub display_name: String,
    pub bot_root: PathBuf,
    pub asset: Asset,
    pub series_ticker: String,
    pub strategy_id: String,
    pub icon_path: PathBuf,
    pub environment: Environment,
    #[serde(default)]
    pub allocation_mode: AllocationMode,
    pub preferred_order_funds: String,
    #[serde(default = "default_order_percent")]
    pub preferred_order_percent: String,
    #[serde(default)]
    pub quantity_rounding: QuantityRounding,
    pub credential_dir: PathBuf,
    /// Asset-specific supplemental source inventory. This is separate from
    /// execution credentials so public alpha can be supervised independently.
    #[serde(default, alias = "btc_source_inventory")]
    pub source_inventory: Option<PathBuf>,
    /// Root containing the read-only signal credentials used by the source
    /// inventory. Secret values never enter profile state.
    #[serde(default, alias = "btc_source_secret_dir")]
    pub source_secret_dir: Option<PathBuf>,
    pub mandatory_sources: Vec<String>,
    pub optional_sources: Vec<String>,
    pub freshness: FreshnessConfig,
    /// Legacy forecast/decision horizons used by the other production
    /// engines. The selected event-driven executable-leg controllers reject
    /// nonzero values because elapsed horizons have no strategy authority.
    #[serde(default)]
    pub horizons: HorizonConfig,
    #[serde(default)]
    pub strategy_params: BTreeMap<String, f64>,
    pub logging: LogConfig,
}

/// The three profiles that share the production executable-leg controller and
/// its selected-only runtime isolation contract.
#[must_use]
pub fn is_selected_leg_id(id: &str) -> bool {
    matches!(
        id,
        "btc-latency-rescue" | "doge-aggressive-extremum" | "sol-flow-exhaustion"
    )
}

#[must_use]
pub fn is_selected_leg_profile(stable_id: &str, strategy_id: &str) -> bool {
    is_selected_leg_id(stable_id) || is_selected_leg_id(strategy_id)
}

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("profile file could not be read: {0}")]
    Io(#[from] std::io::Error),
    #[error("profile TOML is invalid: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("profile is invalid: {0}")]
    Invalid(String),
    #[error("preferred funds is not exact decimal money: {0}")]
    Funds(#[from] DecimalError),
}

impl BotProfile {
    pub fn from_toml_str(input: &str) -> Result<Self, ProfileError> {
        let profile: Self = toml::from_str(input)?;
        profile.validate()?;
        Ok(profile)
    }

    pub fn load(path: &Path) -> Result<Self, ProfileError> {
        let input = std::fs::read_to_string(path)?;
        let mut profile = Self::from_toml_str(&input)?;
        let root = path
            .parent()
            .ok_or_else(|| ProfileError::Invalid("profile has no parent directory".to_owned()))?;
        if profile.bot_root.as_os_str().is_empty() {
            profile.bot_root = root.to_path_buf();
        }
        Ok(profile)
    }

    pub fn validate(&self) -> Result<(), ProfileError> {
        if self.schema_version != 1 {
            return Err(ProfileError::Invalid(format!(
                "unsupported schema_version {}",
                self.schema_version
            )));
        }
        for (name, value) in [
            ("stable_id", &self.stable_id),
            ("display_name", &self.display_name),
            ("strategy_id", &self.strategy_id),
        ] {
            if value.trim().is_empty() {
                return Err(ProfileError::Invalid(format!("{name} cannot be empty")));
            }
        }
        if self.series_ticker != self.asset.series() {
            return Err(ProfileError::Invalid(format!(
                "series {} does not match asset {}",
                self.series_ticker,
                self.asset.display()
            )));
        }
        if !self.bot_root.is_absolute()
            || !self.icon_path.is_absolute()
            || !self.credential_dir.is_absolute()
        {
            return Err(ProfileError::Invalid(
                "bot_root, icon_path, and credential_dir must be absolute".to_owned(),
            ));
        }
        match (&self.source_inventory, &self.source_secret_dir) {
            (None, None) => {}
            (Some(inventory), Some(secrets))
                if inventory.is_absolute() && secrets.is_absolute() => {}
            (Some(_), Some(_)) => {
                return Err(ProfileError::Invalid(
                    "source inventory paths must be absolute".to_owned(),
                ));
            }
            _ => {
                return Err(ProfileError::Invalid(
                    "source_inventory and source_secret_dir must be configured together".to_owned(),
                ));
            }
        }
        let funds = MoneyMicros::from_decimal(&self.preferred_order_funds)?;
        if funds.raw() <= 0 {
            return Err(ProfileError::Invalid(
                "preferred_order_funds must be positive".to_owned(),
            ));
        }
        let percent = PercentMicros::from_decimal(&self.preferred_order_percent)?;
        if percent.raw() <= 0 || percent.raw() > 100_000_000 {
            return Err(ProfileError::Invalid(
                "preferred_order_percent must be above 0 and at most 100".to_owned(),
            ));
        }
        if self.mandatory_sources.is_empty()
            || self
                .mandatory_sources
                .iter()
                .any(|source| source.trim().is_empty())
        {
            return Err(ProfileError::Invalid(
                "mandatory_sources must be non-empty".to_owned(),
            ));
        }
        let mut configured_sources = BTreeSet::new();
        for source in self.mandatory_sources.iter().chain(&self.optional_sources) {
            if !IMPLEMENTED_SOURCE_IDS.contains(&source.as_str()) {
                return Err(ProfileError::Invalid(format!(
                    "source {source} has no production worker"
                )));
            }
            if !configured_sources.insert(source) {
                return Err(ProfileError::Invalid(format!(
                    "source {source} is configured more than once"
                )));
            }
        }
        if self.logging.max_bytes == 0 || self.logging.retained_rotations == 0 {
            return Err(ProfileError::Invalid(
                "logging rotation limits must be positive".to_owned(),
            ));
        }
        let selected_executable_leg = matches!(
            self.strategy_id.as_str(),
            "btc-latency-rescue" | "doge-aggressive-extremum" | "sol-flow-exhaustion"
        );
        if selected_executable_leg && self.horizons != HorizonConfig::default() {
            return Err(ProfileError::Invalid(
                "selected executable-leg profiles may not configure legacy forecast or stale-decision horizons"
                    .to_owned(),
            ));
        }
        if !selected_executable_leg
            && (self.horizons.fast_ms == 0
                || self.horizons.slow_ms == 0
                || self.horizons.entry_stop_before_close_ms == 0
                || self.horizons.stale_decision_ms == 0)
        {
            return Err(ProfileError::Invalid(
                "legacy production horizons must all be positive".to_owned(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn preferred_funds(&self) -> MoneyMicros {
        match MoneyMicros::from_decimal(&self.preferred_order_funds) {
            Ok(value) => value,
            Err(error) => unreachable!("validated profile contains invalid funds: {error}"),
        }
    }

    #[must_use]
    pub fn allocation_settings(&self) -> AllocationSettings {
        AllocationSettings {
            mode: self.allocation_mode,
            fixed_amount: self.preferred_funds(),
            percent: PercentMicros::from_decimal(&self.preferred_order_percent).unwrap_or_else(
                |error| unreachable!("validated profile contains invalid percent: {error}"),
            ),
            rounding: self.quantity_rounding,
        }
    }
}

fn default_order_percent() -> String {
    "1".to_owned()
}

#[cfg(test)]
mod tests {
    use super::{
        BotProfile, Environment, FreshnessConfig, HorizonConfig, LogConfig, is_selected_leg_id,
        is_selected_leg_profile,
    };
    use crate::Asset;
    use crate::{AllocationMode, QuantityRounding};
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn fixture() -> BotProfile {
        BotProfile {
            schema_version: 1,
            stable_id: "btc-test".to_owned(),
            display_name: "BTC Test".to_owned(),
            bot_root: PathBuf::from("/tmp/btc-test"),
            asset: Asset::Btc,
            series_ticker: "KXBTC15M".to_owned(),
            strategy_id: "btc-latency-rescue".to_owned(),
            icon_path: PathBuf::from("/tmp/btc-test/icon.png"),
            environment: Environment::Production,
            allocation_mode: AllocationMode::Fixed,
            preferred_order_funds: "0.10".to_owned(),
            preferred_order_percent: "1".to_owned(),
            quantity_rounding: QuantityRounding::Nearest,
            credential_dir: PathBuf::from("/tmp/btc-test/secrets"),
            source_inventory: None,
            source_secret_dir: None,
            mandatory_sources: vec!["kalshi-active-market".to_owned()],
            optional_sources: Vec::new(),
            freshness: FreshnessConfig {
                market_ms: 3_000,
                private_ms: 5_000,
                spot_ms: 3_000,
                reference_ms: 5_000,
            },
            horizons: HorizonConfig {
                fast_ms: 100,
                slow_ms: 500,
                entry_stop_before_close_ms: 3_000,
                stale_decision_ms: 1_000,
            },
            strategy_params: BTreeMap::new(),
            logging: LogConfig {
                max_bytes: 1_048_576,
                retained_rotations: 2,
            },
        }
    }

    #[test]
    fn profile_rejects_a_source_without_a_production_worker() {
        let mut profile = fixture();
        profile.optional_sources.push("route-quotes".to_owned());
        assert!(
            profile
                .validate()
                .unwrap_err()
                .to_string()
                .contains("no production worker")
        );
    }

    #[test]
    fn profile_rejects_duplicate_mandatory_and_optional_source() {
        let mut profile = fixture();
        profile
            .optional_sources
            .push("kalshi-active-market".to_owned());
        assert!(
            profile
                .validate()
                .unwrap_err()
                .to_string()
                .contains("more than once")
        );
    }

    #[test]
    fn supplemental_source_inventory_is_asset_generic_and_absolute() {
        let mut profile = fixture();
        profile.asset = Asset::Doge;
        profile.series_ticker = Asset::Doge.series().to_owned();
        profile.source_inventory = Some(PathBuf::from("/tmp/doge-sources.json"));
        profile.source_secret_dir = Some(PathBuf::from("/tmp/signal-secrets"));
        profile
            .validate()
            .expect("DOGE supplemental source inventory is valid");
    }

    #[test]
    fn selected_three_d_scope_predicate_is_exact() {
        for selected in [
            "btc-latency-rescue",
            "doge-aggressive-extremum",
            "sol-flow-exhaustion",
        ] {
            assert!(is_selected_leg_id(selected));
        }
        for unselected in [
            "btc-test",
            "btc-latency-rescue-old",
            "doge-aggressive",
            "sol-flow",
            "eth-latency-rescue",
        ] {
            assert!(!is_selected_leg_id(unselected));
        }
        assert!(is_selected_leg_profile(
            "btc-latency-rescue",
            "btc-latency-rescue"
        ));
        assert!(is_selected_leg_profile(
            "btc-latency-rescue",
            "doge-aggressive-extremum"
        ));
        assert!(!is_selected_leg_profile("btc-test", "btc-test"));
    }
}
