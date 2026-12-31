//! Non-secret operator profile and its exact binding to runtime configuration.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use dms_core::config::{ConfigError, CredentialsSource, RuntimeConfig};
use dms_core::kalshi::KALSHI_CONTRACT_GRANULARITY_MICROS;
use dms_domain::{CountMicros, EngineMode};
use dms_math::settlement::SettlementComparison;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const OPERATOR_PROFILE_VERSION: &str = "dms-operator-profile-v2";

mod exact_i64 {
    use std::fmt;

    use serde::de::Visitor;

    use super::*;

    pub fn serialize<S>(value: &i64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.to_string())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ExactI64Visitor;

        impl Visitor<'_> for ExactI64Visitor {
            type Value = i64;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a base-10 i64 string or legacy JSON integer")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(value)
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i64::try_from(value).map_err(E::custom)
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                value.parse::<i64>().map_err(E::custom)
            }
        }

        deserializer.deserialize_any(ExactI64Visitor)
    }
}

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("operator profile field {field} is invalid: {reason}")]
    Invalid { field: &'static str, reason: String },
    #[error("operator profile I/O failed at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("operator profile JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("bound runtime configuration is invalid: {0}")]
    Runtime(#[from] ConfigError),
    #[error(
        "the reviewed runtime template changed: stored fingerprint {stored}, current fingerprint {current}"
    )]
    RuntimeDrift { stored: String, current: String },
    #[error(
        "the persisted operator profile changed: stored fingerprint {stored}, current fingerprint {current}"
    )]
    ProfileDrift { stored: String, current: String },
}

impl ProfileError {
    fn invalid(field: &'static str, reason: impl Into<String>) -> Self {
        Self::Invalid {
            field,
            reason: reason.into(),
        }
    }
}

/// User-owned, non-secret controls edited by the desktop.
///
/// Monetary values use micro-dollars, quantities use contract micros, and
/// durations use nanoseconds. The webview converts decimal display values to
/// these exact integers before invoking Rust.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorProfile {
    pub schema_version: String,
    pub profile_name: String,
    pub runtime_config_path: PathBuf,
    pub math_config_path: PathBuf,
    pub mode: EngineMode,
    pub selected_market_ticker: String,
    pub selected_series_ticker: String,
    #[serde(with = "exact_i64")]
    pub market_end_epoch_ms: i64,
    #[serde(with = "exact_i64")]
    pub final_averaging_window_ns: i64,
    #[serde(with = "exact_i64")]
    pub target_micros: i64,
    pub final_observation_count: u32,
    pub settlement_comparison: SettlementComparison,
    #[serde(with = "exact_i64")]
    pub capital_allocation_micros: i64,
    /// Operator-selected cash represented by a unit-magnitude target. The
    /// initial prototype uses $0.10, and larger magnitudes can exceed it.
    #[serde(alias = "maximum_fee_inclusive_order_funds_micros")]
    #[serde(with = "exact_i64")]
    pub preferred_full_scale_funds_micros: i64,
    #[serde(with = "exact_i64")]
    pub minimum_order_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_order_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub order_increment_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_yes_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_no_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_aggregate_count_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_loss_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_drawdown_micros: i64,
    #[serde(with = "exact_i64")]
    pub maximum_holding_ns: i64,
    #[serde(with = "exact_i64")]
    pub force_reduce_before_close_ns: i64,
    pub write_tokens_per_second: u32,
    pub burst_tokens: u32,
    pub cancel_reserve_tokens: u32,
    pub maker_enabled: bool,
    pub taker_enabled: bool,
}

impl OperatorProfile {
    pub fn validate(&self) -> Result<(), ProfileError> {
        self.validate_identity()?;
        self.validate_financial_limits()?;
        self.validate_quantity_limits()?;
        self.validate_operational_limits()
    }

    fn validate_identity(&self) -> Result<(), ProfileError> {
        if self.schema_version != OPERATOR_PROFILE_VERSION {
            return Err(ProfileError::invalid(
                "schema_version",
                format!("must equal {OPERATOR_PROFILE_VERSION}"),
            ));
        }
        for (field, value) in [
            ("profile_name", self.profile_name.as_str()),
            (
                "selected_market_ticker",
                self.selected_market_ticker.as_str(),
            ),
            (
                "selected_series_ticker",
                self.selected_series_ticker.as_str(),
            ),
        ] {
            if value.trim().is_empty() {
                return Err(ProfileError::invalid(field, "must not be empty"));
            }
        }
        for (field, path) in [
            ("runtime_config_path", &self.runtime_config_path),
            ("math_config_path", &self.math_config_path),
        ] {
            if !path.is_absolute() {
                return Err(ProfileError::invalid(
                    field,
                    "must be an absolute local path",
                ));
            }
        }
        Ok(())
    }

    fn validate_financial_limits(&self) -> Result<(), ProfileError> {
        if self.capital_allocation_micros <= 0
            || self.preferred_full_scale_funds_micros <= 0
            || self.maximum_loss_micros <= 0
            || self.maximum_drawdown_micros <= 0
            || self.maximum_loss_micros > self.capital_allocation_micros
            || self.maximum_drawdown_micros > self.capital_allocation_micros
        {
            return Err(ProfileError::invalid(
                "capital_allocation_micros/preferred_full_scale_funds_micros/maximum_loss_micros/maximum_drawdown_micros",
                "capital, the preferred full-scale funds dial, and both loss fields must be positive; configured loss fields may not exceed allocated capital",
            ));
        }
        Ok(())
    }

    fn validate_quantity_limits(&self) -> Result<(), ProfileError> {
        let quantities = [
            self.minimum_order_count_micros,
            self.maximum_order_count_micros,
            self.order_increment_count_micros,
            self.maximum_yes_count_micros,
            self.maximum_no_count_micros,
            self.maximum_aggregate_count_micros,
        ];
        if quantities
            .iter()
            .any(|value| *value <= 0 || *value % KALSHI_CONTRACT_GRANULARITY_MICROS != 0)
        {
            return Err(ProfileError::invalid(
                "order/position/exposure quantities",
                "all quantities must be positive multiples of 0.01 contract",
            ));
        }
        if self.maximum_order_count_micros < self.minimum_order_count_micros
            || self.minimum_order_count_micros % self.order_increment_count_micros != 0
            || self.maximum_order_count_micros % self.order_increment_count_micros != 0
            || self.maximum_order_count_micros > self.maximum_yes_count_micros
            || self.maximum_order_count_micros > self.maximum_no_count_micros
            || self.maximum_aggregate_count_micros < self.maximum_yes_count_micros
            || self.maximum_aggregate_count_micros < self.maximum_no_count_micros
        {
            return Err(ProfileError::invalid(
                "order/position/exposure quantities",
                "minimum and maximum order must align to the operator increment, maximum must cover minimum and fit both side limits, and aggregate exposure must cover each side limit",
            ));
        }
        Ok(())
    }

    fn validate_operational_limits(&self) -> Result<(), ProfileError> {
        let market_end_ns = self.market_end_ns()?;
        if self.market_end_epoch_ms <= 0
            || self.final_averaging_window_ns <= 0
            || market_end_ns
                .checked_sub(self.final_averaging_window_ns)
                .is_none_or(|start| start <= 0)
            || self.target_micros <= 0
            || self.final_observation_count == 0
        {
            return Err(ProfileError::invalid(
                "market_end_epoch_ms/final_averaging_window_ns/target_micros/final_observation_count",
                "must define a positive, ordered, explicitly reviewed settlement window",
            ));
        }
        if self.maximum_holding_ns <= 0 || self.force_reduce_before_close_ns <= 0 {
            return Err(ProfileError::invalid(
                "maximum_holding_ns/force_reduce_before_close_ns",
                "both durations must be positive",
            ));
        }
        if self.write_tokens_per_second == 0
            || self.burst_tokens == 0
            || self.cancel_reserve_tokens == 0
            || self.cancel_reserve_tokens >= self.burst_tokens
        {
            return Err(ProfileError::invalid(
                "write_tokens_per_second/burst_tokens/cancel_reserve_tokens",
                "rates must be positive and cancel reserve must be smaller than burst",
            ));
        }
        if !self.maker_enabled && !self.taker_enabled {
            return Err(ProfileError::invalid(
                "maker_enabled/taker_enabled",
                "at least one execution style must be enabled",
            ));
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> Result<String, ProfileError> {
        self.validate()?;
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }

    pub fn market_end_ns(&self) -> Result<i64, ProfileError> {
        self.market_end_epoch_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| {
                ProfileError::invalid("market_end_epoch_ms", "nanosecond conversion overflow")
            })
    }

    /// Applies every user-editable control to the same [`RuntimeConfig`] fields
    /// consumed by live sizing, risk, and action selection, then runs the full
    /// runtime validator.
    pub fn bind_runtime_config(
        &self,
        runtime_config: RuntimeConfig,
    ) -> Result<BoundOperatorProfile, ProfileError> {
        let runtime_template_sha256 =
            format!("{:x}", Sha256::digest(serde_json::to_vec(&runtime_config)?));
        self.bind_runtime_config_with_source_hash(runtime_config, runtime_template_sha256)
    }

    fn bind_runtime_config_with_source_hash(
        &self,
        mut runtime_config: RuntimeConfig,
        runtime_template_sha256: String,
    ) -> Result<BoundOperatorProfile, ProfileError> {
        self.validate()?;
        runtime_config.mode = self.mode;
        runtime_config.market_series_filters = vec![self.selected_series_ticker.trim().to_owned()];
        runtime_config.capital_allocation_micros = self.capital_allocation_micros;
        runtime_config
            .order_size_policy
            .preferred_full_scale_funds_micros = self.preferred_full_scale_funds_micros;
        runtime_config.order_size_policy.minimum = count(
            self.minimum_order_count_micros,
            "minimum_order_count_micros",
        )?;
        runtime_config.order_size_policy.maximum = count(
            self.maximum_order_count_micros,
            "maximum_order_count_micros",
        )?;
        runtime_config.order_size_policy.increment = count(
            self.order_increment_count_micros,
            "order_increment_count_micros",
        )?;
        runtime_config.position_limits.maximum_yes =
            count(self.maximum_yes_count_micros, "maximum_yes_count_micros")?;
        runtime_config.position_limits.maximum_no =
            count(self.maximum_no_count_micros, "maximum_no_count_micros")?;
        runtime_config
            .aggregate_exposure_limits
            .maximum_open_and_pending = count(
            self.maximum_aggregate_count_micros,
            "maximum_aggregate_count_micros",
        )?;
        runtime_config.loss_and_drawdown_limits.maximum_loss_micros = self.maximum_loss_micros;
        runtime_config
            .loss_and_drawdown_limits
            .maximum_drawdown_micros = self.maximum_drawdown_micros;
        runtime_config.exit_continuation_config.maximum_holding_ns =
            nonzero_u64(self.maximum_holding_ns, "maximum_holding_ns")?;
        runtime_config
            .settlement_carry_config
            .force_reduce_before_close_ns = nonzero_u64(
            self.force_reduce_before_close_ns,
            "force_reduce_before_close_ns",
        )?;
        runtime_config.order_rate_policy.write_tokens_per_second =
            nonzero_u32(self.write_tokens_per_second, "write_tokens_per_second")?;
        runtime_config.order_rate_policy.burst_tokens =
            nonzero_u32(self.burst_tokens, "burst_tokens")?;
        runtime_config.cancel_reserve_policy.reserved_write_tokens =
            nonzero_u32(self.cancel_reserve_tokens, "cancel_reserve_tokens")?;
        runtime_config.maker_enabled = self.maker_enabled;
        runtime_config.taker_enabled = self.taker_enabled;
        runtime_config.validate()?;

        let profile_fingerprint = self.fingerprint()?;
        let active_config_fingerprint = runtime_config.fingerprint()?;
        Ok(BoundOperatorProfile {
            stored: StoredOperatorProfile {
                profile: self.clone(),
                profile_fingerprint,
                runtime_template_sha256,
                active_config_fingerprint,
            },
            runtime_config,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredOperatorProfile {
    pub profile: OperatorProfile,
    pub profile_fingerprint: String,
    pub runtime_template_sha256: String,
    pub active_config_fingerprint: String,
}

#[derive(Debug, Clone)]
pub struct BoundOperatorProfile {
    pub stored: StoredOperatorProfile,
    pub runtime_config: RuntimeConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OperatorProfileStatus {
    pub configured: bool,
    pub profile: Option<OperatorProfile>,
    pub profile_fingerprint: Option<String>,
    pub deployed_profile_sha256: Option<String>,
    pub runtime_template_sha256: Option<String>,
    pub active_config_fingerprint: Option<String>,
    pub credential_reference: Option<String>,
    pub storage_path: String,
    pub validation_error: Option<String>,
}

impl OperatorProfileStatus {
    pub fn new(
        storage_path: &Path,
        bound: Option<&BoundOperatorProfile>,
        validation_error: Option<String>,
    ) -> Self {
        let stored = bound.map(|value| &value.stored);
        let deployed_profile_sha256 = stored.and_then(|_| {
            fs::read(storage_path)
                .ok()
                .map(|bytes| format!("{:x}", Sha256::digest(bytes)))
        });
        Self {
            configured: stored.is_some() && validation_error.is_none(),
            profile: stored.map(|value| value.profile.clone()),
            profile_fingerprint: stored.map(|value| value.profile_fingerprint.clone()),
            deployed_profile_sha256,
            runtime_template_sha256: stored.map(|value| value.runtime_template_sha256.clone()),
            active_config_fingerprint: stored.map(|value| value.active_config_fingerprint.clone()),
            credential_reference: bound.map(|value| {
                match &value.runtime_config.kalshi_credentials_source {
                    CredentialsSource::Environment {
                        key_id_variable,
                        private_key_path_variable,
                    } => format!(
                        "environment references: {key_id_variable}, {private_key_path_variable}"
                    ),
                    CredentialsSource::OperatorFile { descriptor_path } => {
                        format!("operator descriptor: {}", descriptor_path.display())
                    }
                }
            }),
            storage_path: storage_path.display().to_string(),
            validation_error,
        }
    }
}

pub fn bind_profile_from_file(
    profile: &OperatorProfile,
) -> Result<BoundOperatorProfile, ProfileError> {
    let path = &profile.runtime_config_path;
    let bytes = fs::read(path).map_err(|source| ProfileError::Io {
        path: path.clone(),
        source,
    })?;
    let runtime_config = serde_json::from_slice(&bytes)?;
    profile.bind_runtime_config_with_source_hash(
        runtime_config,
        format!("{:x}", Sha256::digest(&bytes)),
    )
}

/// Load a raw operator-profile seed and bind it to the exact runtime bytes it
/// references. The desktop uses this only when its prototype-local stored
/// profile does not exist yet.
pub fn bind_profile_seed_from_file(seed_path: &Path) -> Result<BoundOperatorProfile, ProfileError> {
    let bytes = fs::read(seed_path).map_err(|source| ProfileError::Io {
        path: seed_path.to_path_buf(),
        source,
    })?;
    let profile: OperatorProfile = serde_json::from_slice(&bytes)?;
    bind_profile_from_file(&profile)
}

pub fn save_bound_profile(
    storage_path: &Path,
    bound: &BoundOperatorProfile,
) -> Result<(), ProfileError> {
    if let Some(parent) = storage_path.parent() {
        fs::create_dir_all(parent).map_err(|source| ProfileError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
    }
    let mut encoded = serde_json::to_vec_pretty(&bound.stored)?;
    encoded.push(b'\n');
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(storage_path)
        .map_err(|source| ProfileError::Io {
            path: storage_path.to_path_buf(),
            source,
        })?;
    file.write_all(&encoded)
        .and_then(|()| file.sync_all())
        .map_err(|source| ProfileError::Io {
            path: storage_path.to_path_buf(),
            source,
        })
}

pub fn load_bound_profile(
    storage_path: &Path,
) -> Result<Option<BoundOperatorProfile>, ProfileError> {
    if !storage_path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(storage_path).map_err(|source| ProfileError::Io {
        path: storage_path.to_path_buf(),
        source,
    })?;
    let stored: StoredOperatorProfile = serde_json::from_slice(&bytes)?;
    let current_profile_fingerprint = stored.profile.fingerprint()?;
    if current_profile_fingerprint != stored.profile_fingerprint {
        return Err(ProfileError::ProfileDrift {
            stored: stored.profile_fingerprint,
            current: current_profile_fingerprint,
        });
    }
    let rebound = bind_profile_from_file(&stored.profile)?;
    if rebound.stored.runtime_template_sha256 != stored.runtime_template_sha256 {
        return Err(ProfileError::RuntimeDrift {
            stored: stored.runtime_template_sha256,
            current: rebound.stored.runtime_template_sha256,
        });
    }
    if rebound.stored.active_config_fingerprint != stored.active_config_fingerprint {
        return Err(ProfileError::RuntimeDrift {
            stored: stored.active_config_fingerprint,
            current: rebound.stored.active_config_fingerprint,
        });
    }
    Ok(Some(rebound))
}

fn count(value: i64, field: &'static str) -> Result<CountMicros, ProfileError> {
    CountMicros::new(value).map_err(|error| ProfileError::invalid(field, error.to_string()))
}

fn nonzero_u64(value: i64, field: &'static str) -> Result<NonZeroU64, ProfileError> {
    u64::try_from(value)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| ProfileError::invalid(field, "must fit a positive u64"))
}

fn nonzero_u32(value: u32, field: &'static str) -> Result<NonZeroU32, ProfileError> {
    NonZeroU32::new(value).ok_or_else(|| ProfileError::invalid(field, "must be positive"))
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn profile() -> OperatorProfile {
        OperatorProfile {
            schema_version: OPERATOR_PROFILE_VERSION.to_owned(),
            profile_name: "supervised".to_owned(),
            runtime_config_path: PathBuf::from(r"C:\reviewed\runtime.json"),
            math_config_path: PathBuf::from(r"C:\reviewed\math.json"),
            mode: EngineMode::Live,
            selected_market_ticker: "KXBTC-TEST".to_owned(),
            selected_series_ticker: "KXBTC".to_owned(),
            market_end_epoch_ms: 2_000_000,
            final_averaging_window_ns: 900_000_000_000,
            target_micros: 100_000_000,
            final_observation_count: 900,
            settlement_comparison: SettlementComparison::GreaterOrEqual,
            capital_allocation_micros: 100_000_000,
            preferred_full_scale_funds_micros: 100_000,
            minimum_order_count_micros: 10_000,
            maximum_order_count_micros: 100_000,
            order_increment_count_micros: 10_000,
            maximum_yes_count_micros: 1_000_000,
            maximum_no_count_micros: 1_000_000,
            maximum_aggregate_count_micros: 2_000_000,
            maximum_loss_micros: 10_000_000,
            maximum_drawdown_micros: 5_000_000,
            maximum_holding_ns: 30_000_000_000,
            force_reduce_before_close_ns: 5_000_000_000,
            write_tokens_per_second: 10,
            burst_tokens: 20,
            cancel_reserve_tokens: 5,
            maker_enabled: true,
            taker_enabled: true,
        }
    }

    fn runtime_config() -> RuntimeConfig {
        let mut encoded =
            include_str!("../../../config/runtime.operator-required.template.json").to_owned();
        for (token, replacement) in [
            ("OPERATOR_REQUIRED_live_shadow_or_replay", "\"replay\""),
            ("OPERATOR_REQUIRED_SERIES_FILTER", "\"KXBTC\""),
            ("OPERATOR_REQUIRED_HTTPS_URL", "\"https://example.invalid\""),
            ("OPERATOR_REQUIRED_WSS_URL", "\"wss://example.invalid\""),
            ("OPERATOR_REQUIRED_SCHEMA_VERSION", "\"test-v1\""),
            (
                "OPERATOR_REQUIRED_ENVIRONMENT_VARIABLE_NAME",
                "\"DMS_TEST\"",
            ),
            ("OPERATOR_REQUIRED_HOST", "\"example.invalid\""),
            ("OPERATOR_REQUIRED_CURRENT_SERIES_FEE_TYPE", "\"quadratic\""),
            ("OPERATOR_REQUIRED_CURRENT_FEE_SCHEDULE_ID", "\"test-fee\""),
            ("OPERATOR_REQUIRED_EXACT_ARM_TEXT", "\"arm-test\""),
            ("OPERATOR_REQUIRED_EXACT_START_TEXT", "\"start-test\""),
            ("OPERATOR_REQUIRED_EXACT_KILL_TEXT", "\"kill-test\""),
            ("OPERATOR_REQUIRED_LOCAL_PATH", "\"test-path\""),
            (
                "OPERATOR_REQUIRED_SHA256",
                "\"0000000000000000000000000000000000000000000000000000000000000000\"",
            ),
            ("OPERATOR_REQUIRED_SOURCE_ID", "\"venue\""),
            ("OPERATOR_REQUIRED_PAIR", "\"btcusd\""),
            ("OPERATOR_REQUIRED_JSON_VALUE", "{}"),
            (
                "OPERATOR_REQUIRED_bitstamp_coinbase_paxos_kraken_gemini_bullish_crypto_com_or_lmax_digital",
                "\"coinbase\"",
            ),
            (
                "OPERATOR_REQUIRED_snapshot_each_message_or_snapshot_then_delta",
                "\"snapshot_each_message\"",
            ),
            (
                "OPERATOR_REQUIRED_taker_at_cross_or_maker",
                "\"taker_at_cross\"",
            ),
            ("OPERATOR_REQUIRED_BOOL", "true"),
            ("OPERATOR_REQUIRED_CURRENT_FEE_EFFECTIVE_I64", "1"),
            ("OPERATOR_REQUIRED_CURRENT_FEE_EXPIRY_I64_OR_NULL", "null"),
            ("OPERATOR_REQUIRED_CURRENT_NONNEGATIVE_I64", "0"),
            ("OPERATOR_REQUIRED_CURRENT_NONZERO_U32", "1"),
            ("OPERATOR_REQUIRED_CURRENT_POSITIVE_I64", "1"),
            ("OPERATOR_REQUIRED_CURRENT_RESOLVED_U32", "0"),
            ("OPERATOR_REQUIRED_NONNEGATIVE_I64", "0"),
            ("OPERATOR_REQUIRED_NONZERO_U16", "1"),
            ("OPERATOR_REQUIRED_NONZERO_U32", "2"),
            ("OPERATOR_REQUIRED_NONZERO_U64", "2"),
            ("OPERATOR_REQUIRED_POSITIVE_I64", "10000"),
            ("OPERATOR_REQUIRED_COUNT_MICROS", "10000"),
            ("OPERATOR_REQUIRED_I32", "0"),
            ("OPERATOR_REQUIRED_I64", "1"),
            ("OPERATOR_REQUIRED_U32", "1"),
            (
                "OPERATOR_REQUIRED_U32_BELOW_1000000_ZERO_DISABLES_RUNNERS",
                "0",
            ),
            ("OPERATOR_REQUIRED_U32_IN_1_TO_1000000", "500000"),
            ("OPERATOR_REQUIRED_U32_PPM_ZERO_DISABLES", "0"),
            ("OPERATOR_REQUIRED_U32_ZERO_DISABLES", "0"),
        ] {
            encoded = encoded.replace(&format!("\"{token}\""), replacement);
        }
        assert!(!encoded.contains("OPERATOR_REQUIRED"));
        let mut value: serde_json::Value = serde_json::from_str(&encoded).expect("template JSON");
        value["kalshi_rest_endpoint"]["url"] =
            serde_json::Value::String("https://example.invalid".to_owned());
        value["kalshi_ws_endpoint"]["url"] =
            serde_json::Value::String("wss://example.invalid".to_owned());
        value["kalshi_execution_policy"]["approved_rest_host"] =
            serde_json::Value::String("example.invalid".to_owned());
        value["optional_leader_adapter_config_by_source"] = serde_json::json!({});
        value["kalshi_execution_policy"]["writer_lease_path"] =
            serde_json::Value::String("writer-lease".to_owned());
        value["kill_switch_config"]["file_path"] =
            serde_json::Value::String("kill-switch".to_owned());
        value["maker_quote_lifecycle_config"]["maximum_rest_ns"] = serde_json::json!(2);
        value["maker_quote_lifecycle_config"]["cancel_before_valid_until_ns"] =
            serde_json::json!(1);
        value["order_rate_policy"]["burst_tokens"] = serde_json::json!(2);
        value["cancel_reserve_policy"]["reserved_write_tokens"] = serde_json::json!(1);
        serde_json::from_value(value).expect("valid test-only runtime config")
    }

    #[test]
    fn profile_validation_is_specific_and_has_no_hidden_cap() {
        let mut value = profile();
        value.capital_allocation_micros = 9_100_000_000_000_000;
        value.maximum_loss_micros = 1;
        value.maximum_drawdown_micros = 1;
        value.validate().expect("operator chooses the allocation");
        let encoded = serde_json::to_value(&value).expect("exact profile JSON");
        assert_eq!(
            encoded["capital_allocation_micros"],
            serde_json::Value::String("9100000000000000".to_owned())
        );
        assert_eq!(
            serde_json::from_value::<OperatorProfile>(encoded)
                .expect("exact round trip")
                .capital_allocation_micros,
            value.capital_allocation_micros
        );

        value.minimum_order_count_micros = 1;
        let error = value.validate().expect_err("granularity");
        assert!(error.to_string().contains("0.01 contract"));
    }

    #[test]
    fn profile_fingerprint_changes_with_an_enforced_limit() {
        let first = profile();
        let mut second = first.clone();
        second.maximum_loss_micros += 1;
        assert_ne!(
            first.fingerprint().expect("first"),
            second.fingerprint().expect("second")
        );
    }

    #[test]
    fn market_end_conversion_is_exact_and_checked() {
        let value = profile();
        assert_eq!(value.market_end_ns().expect("convert"), 2_000_000_000_000);

        let mut overflowing = value;
        overflowing.market_end_epoch_ms = i64::MAX;
        assert!(overflowing.market_end_ns().is_err());
    }

    #[test]
    fn reserve_must_remain_below_the_burst_budget() {
        let mut value = profile();
        value.cancel_reserve_tokens = value.burst_tokens;
        let error = value.validate().expect_err("reserve");
        assert!(error.to_string().contains("smaller than burst"));
    }

    #[test]
    fn every_profile_control_reaches_the_enforced_runtime_config() {
        let profile = profile();
        let bound = profile
            .bind_runtime_config(runtime_config())
            .expect("bind profile");
        let runtime = &bound.runtime_config;
        assert_eq!(runtime.mode, profile.mode);
        assert_eq!(
            runtime.market_series_filters,
            vec![profile.selected_series_ticker.clone()]
        );
        assert_eq!(
            runtime.capital_allocation_micros,
            profile.capital_allocation_micros
        );
        assert_eq!(
            runtime.order_size_policy.preferred_full_scale_funds_micros,
            profile.preferred_full_scale_funds_micros
        );
        assert_eq!(
            runtime.order_size_policy.minimum.raw(),
            profile.minimum_order_count_micros
        );
        assert_eq!(
            runtime.order_size_policy.maximum.raw(),
            profile.maximum_order_count_micros
        );
        assert_eq!(
            runtime.order_size_policy.increment.raw(),
            profile.order_increment_count_micros
        );
        assert_eq!(
            runtime.position_limits.maximum_yes.raw(),
            profile.maximum_yes_count_micros
        );
        assert_eq!(
            runtime.position_limits.maximum_no.raw(),
            profile.maximum_no_count_micros
        );
        assert_eq!(
            runtime
                .aggregate_exposure_limits
                .maximum_open_and_pending
                .raw(),
            profile.maximum_aggregate_count_micros
        );
        assert_eq!(
            runtime.loss_and_drawdown_limits.maximum_loss_micros,
            profile.maximum_loss_micros
        );
        assert_eq!(
            runtime.loss_and_drawdown_limits.maximum_drawdown_micros,
            profile.maximum_drawdown_micros
        );
        assert_eq!(
            runtime.exit_continuation_config.maximum_holding_ns.get(),
            u64::try_from(profile.maximum_holding_ns).expect("positive")
        );
        assert_eq!(
            runtime
                .settlement_carry_config
                .force_reduce_before_close_ns
                .get(),
            u64::try_from(profile.force_reduce_before_close_ns).expect("positive")
        );
        assert_eq!(
            runtime.order_rate_policy.write_tokens_per_second.get(),
            profile.write_tokens_per_second
        );
        assert_eq!(
            runtime.order_rate_policy.burst_tokens.get(),
            profile.burst_tokens
        );
        assert_eq!(
            runtime.cancel_reserve_policy.reserved_write_tokens.get(),
            profile.cancel_reserve_tokens
        );
        assert_eq!(runtime.maker_enabled, profile.maker_enabled);
        assert_eq!(runtime.taker_enabled, profile.taker_enabled);
        assert_eq!(
            runtime.operator_limits().capital_allocation_micros,
            profile.capital_allocation_micros
        );
        assert_eq!(
            bound.stored.active_config_fingerprint,
            runtime.fingerprint().expect("runtime fingerprint")
        );
    }

    #[test]
    fn per_order_funds_can_be_raised_without_changing_model_topology() {
        let low_profile = profile();
        let low = low_profile
            .bind_runtime_config(runtime_config())
            .expect("bind low profile")
            .runtime_config;
        let mut high_profile = low_profile;
        high_profile.preferred_full_scale_funds_micros = 50_000_000;
        let high = high_profile
            .bind_runtime_config(runtime_config())
            .expect("bind high profile")
            .runtime_config;

        assert_eq!(
            low.order_size_policy.preferred_full_scale_funds_micros,
            100_000
        );
        assert_eq!(
            high.order_size_policy.preferred_full_scale_funds_micros,
            50_000_000
        );
        assert_eq!(
            low.calibration_topology_fingerprint(&[]).unwrap(),
            high.calibration_topology_fingerprint(&[]).unwrap()
        );
    }

    #[test]
    fn persisted_profile_rebinds_to_the_same_runtime_fingerprint() {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-ui-profile-{suffix}"));
        fs::create_dir_all(&directory).expect("temp directory");
        let runtime_path = directory.join("runtime.json");
        let storage_path = directory.join("operator-profile.json");
        fs::write(
            &runtime_path,
            serde_json::to_vec_pretty(&runtime_config()).expect("runtime JSON"),
        )
        .expect("write runtime");

        let mut profile = profile();
        profile.runtime_config_path = runtime_path.clone();
        profile.math_config_path = directory.join("math.json");
        let bound = bind_profile_from_file(&profile).expect("bind file");
        save_bound_profile(&storage_path, &bound).expect("save profile");
        let loaded = load_bound_profile(&storage_path)
            .expect("load profile")
            .expect("stored profile");
        let runtime_bytes = fs::read(&runtime_path).expect("runtime bytes");
        assert_eq!(
            loaded.stored.runtime_template_sha256,
            format!("{:x}", Sha256::digest(runtime_bytes))
        );
        assert_eq!(
            loaded.stored.active_config_fingerprint,
            bound.stored.active_config_fingerprint
        );
        assert_eq!(loaded.runtime_config, bound.runtime_config);
        let status = OperatorProfileStatus::new(&storage_path, Some(&loaded), None);
        assert_eq!(
            status.deployed_profile_sha256,
            Some(format!(
                "{:x}",
                Sha256::digest(fs::read(&storage_path).expect("deployed profile bytes"))
            ))
        );
        let mut drifted_runtime = fs::read(&runtime_path).expect("runtime before byte drift");
        drifted_runtime.push(b'\n');
        fs::write(&runtime_path, drifted_runtime).expect("write byte-only drift");
        assert!(matches!(
            load_bound_profile(&storage_path),
            Err(ProfileError::RuntimeDrift { .. })
        ));
        fs::remove_dir_all(directory).expect("remove isolated temp directory");
    }
}
