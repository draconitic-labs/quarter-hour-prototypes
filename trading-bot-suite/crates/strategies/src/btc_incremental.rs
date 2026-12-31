use std::collections::BTreeMap;

use crate::math::FeatureTracker;
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::CausalMarketState;

pub struct BtcIncrementalState {
    config: StrategyConfig,
    features: FeatureTracker,
    source_versions: BTreeMap<String, u64>,
    dependency_score: f64,
    changed_dependencies: usize,
    family_versions: BTreeMap<&'static str, (u64, u64)>,
    family_forecasts: BTreeMap<&'static str, f64>,
    forecast_generation: u64,
}

impl BtcIncrementalState {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            source_versions: BTreeMap::new(),
            dependency_score: 0.0,
            changed_dependencies: 0,
            family_versions: BTreeMap::new(),
            family_forecasts: BTreeMap::new(),
            forecast_generation: 0,
        }
    }
}

impl Strategy for BtcIncrementalState {
    fn id(&self) -> &'static str {
        "btc-incremental-state"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for incremental dependencies",
            );
        };
        self.changed_dependencies = state
            .sources
            .iter()
            .filter(|(id, source)| {
                self.config.required_sources.contains(id)
                    && self.source_versions.get(*id).copied().unwrap_or_default() != source.version
            })
            .count();
        for id in &self.config.required_sources {
            if let Some(source) = state.sources.get(id) {
                self.source_versions.insert(id.clone(), source.version);
            }
        }
        let spot_version = (
            state
                .sources
                .get("coinbase-spot")
                .map_or(0, |source| source.version),
            state
                .sources
                .get("kraken-spot")
                .map_or(0, |source| source.version),
        );
        let reference_version = state
            .sources
            .get("settlement-reference-state")
            .map_or((0, 0), |source| (source.version, 0));
        let kalshi_version = state
            .sources
            .get("kalshi-active-market")
            .map_or((0, 0), |source| (source.version, 0));
        let family_cap = self.config.parameter("family_cap", 0.20).max(1e-6);
        let dependencies = [
            (
                "spot",
                spot_version,
                (90.0 * features.spot_return + 0.02 * features.signed_flow)
                    .clamp(-family_cap, family_cap),
            ),
            (
                "reference",
                reference_version,
                (70.0 * features.reference_return).clamp(-family_cap, family_cap),
            ),
            (
                "kalshi_response",
                kalshi_version,
                (-0.20 * features.kalshi_return).clamp(-family_cap, family_cap),
            ),
        ];
        let mut changed_families = 0_usize;
        for (family, version, innovation) in dependencies {
            if self.family_versions.get(family).copied() != Some(version) {
                self.family_versions.insert(family, version);
                self.family_forecasts.insert(family, innovation);
                changed_families += 1;
            }
        }
        let decay = self.config.parameter("decay", 0.82).clamp(0.0, 0.999);
        let innovation = self.family_forecasts.values().sum::<f64>();
        if changed_families > 0 {
            self.dependency_score = decay * self.dependency_score + (1.0 - decay) * innovation;
            self.forecast_generation = self.forecast_generation.saturating_add(1);
        }
        let predicted_yes_mid = (features.kalshi_mid + self.dependency_score.clamp(-0.35, 0.35))
            .clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            0.0,
            format!(
                "incremental dependency graph source_changes={}; family_changes={changed_families}; forecast_generation={}; innovation={innovation:.5}; cached_families={}",
                self.changed_dependencies,
                self.forecast_generation,
                self.family_forecasts.len(),
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.source_versions.clear();
        self.dependency_score = 0.0;
        self.changed_dependencies = 0;
        self.family_versions.clear();
        self.family_forecasts.clear();
        self.forecast_generation = 0;
    }
    fn alpha_digest(&self) -> u64 {
        self.dependency_score.to_bits() ^ self.forecast_generation
    }
}
