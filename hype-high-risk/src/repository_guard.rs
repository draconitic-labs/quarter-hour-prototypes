use std::path::{Component, Path};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReuseCategory {
    UiPresentation,
    GenericInteraction,
    Strategy,
    MarketData,
    Model,
    State,
    Execution,
    Configuration,
    Test,
    Operations,
}

impl ReuseCategory {
    fn is_allowed_reference_reuse(self) -> bool {
        matches!(self, Self::UiPresentation | Self::GenericInteraction)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReuseProvenance {
    pub source_path: String,
    pub destination_path: String,
    pub category: ReuseCategory,
    pub source_sha256: String,
    pub notes: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RepositoryGuardError {
    #[error("reference-bot reuse is restricted to UI presentation and generic interaction: {0}")]
    ForbiddenReferenceReuse(String),
    #[error("production risk/sizing constant is forbidden: {0}")]
    ProductionRiskConstant(String),
}

pub fn validate_reference_reuse(records: &[ReuseProvenance]) -> Result<(), RepositoryGuardError> {
    for record in records {
        if is_reference_bot_path(&record.source_path)
            && !record.category.is_allowed_reference_reuse()
        {
            return Err(RepositoryGuardError::ForbiddenReferenceReuse(
                record.source_path.clone(),
            ));
        }
    }
    Ok(())
}

pub fn is_reference_bot_path(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    (1..=7).any(|index| lower.contains(&format!("bitcoinprototypeupdate{index}")))
        || lower.contains("solana")
        || lower.contains("dogs")
}

/// Checks production Rust/TOML text without confusing venue grid fields such
/// as quantity_increment with capital or sizing doctrine.
pub fn validate_no_production_risk_constants(
    path: &Path,
    text: &str,
) -> Result<(), RepositoryGuardError> {
    if is_archive_or_evidence(path) {
        return Ok(());
    }

    let explicit_forbidden = [
        ["operator_", "position_limit"].concat(),
        ["minimum_", "probe_quantity"].concat(),
        ["max_orders_", "per_transition"].concat(),
        ["fixed_order_", "quantity"].concat(),
        ["capital_", "limit"].concat(),
        ["debit_", "limit"].concat(),
        ["exposure_", "limit"].concat(),
        ["loss_", "limit"].concat(),
    ];
    for (line_number, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.starts_with('#') || trimmed.starts_with("//") {
            continue;
        }
        let lower = trimmed.to_ascii_lowercase();
        if explicit_forbidden
            .iter()
            .any(|name| lower.contains(name.as_str()))
        {
            return Err(RepositoryGuardError::ProductionRiskConstant(format!(
                "{}:{}",
                path.display(),
                line_number + 1
            )));
        }
        let declares_numeric_constant = (lower.contains("const ") || lower.contains("static "))
            && ["capital", "quantity", "debit", "exposure", "loss"]
                .iter()
                .any(|token| lower.contains(token))
            && lower.chars().any(|character| character.is_ascii_digit());
        if declares_numeric_constant {
            return Err(RepositoryGuardError::ProductionRiskConstant(format!(
                "{}:{}",
                path.display(),
                line_number + 1
            )));
        }
    }
    Ok(())
}

fn is_archive_or_evidence(path: &Path) -> bool {
    path.components().any(|component| match component {
        Component::Normal(name) => {
            let name = name.to_string_lossy();
            name.starts_with("HYPE_Kalshi_15m_Dual_Momentum_Bot_Skeleton_CORRECTED_")
                || name.starts_with("kalshi_15m_dual_momentum_bot_skeletons_")
                || name.ends_with("_evidence")
        }
        _ => false,
    })
}
