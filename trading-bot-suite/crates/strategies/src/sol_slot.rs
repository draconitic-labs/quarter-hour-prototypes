use std::f64::consts::TAU;

use crate::math::FeatureTracker;
use crate::{Strategy, StrategyConfig, make_catch_up_decision};
use bot_domain::{CausalMarketState, SourceValue};

pub struct SolHybridSlot {
    config: StrategyConfig,
    features: FeatureTracker,
    last_rpc_version: Option<u64>,
    last_slot: u64,
    last_fork_epoch: u64,
    last_commitment: f64,
    saltation: f64,
    leader_phase: f64,
    fork_reset: bool,
    price_direction: f64,
    score: f64,
}

impl SolHybridSlot {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            features: FeatureTracker::default(),
            last_rpc_version: None,
            last_slot: 0,
            last_fork_epoch: 0,
            last_commitment: 0.0,
            saltation: 0.0,
            leader_phase: 0.0,
            fork_reset: false,
            price_direction: 0.0,
            score: 0.0,
        }
    }
}

impl Strategy for SolHybridSlot {
    fn id(&self) -> &'static str {
        "sol-hybrid-slot"
    }
    fn requirements(&self) -> &[String] {
        &self.config.required_sources
    }

    fn update(&mut self, state: &CausalMarketState) -> bot_domain::TargetDecision {
        let Some(features) = self.features.update(state, &self.config) else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "waiting for hybrid slot inputs",
            );
        };
        let Some(rpc_source) = state.sources.get("solana-mainnet-rpc") else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "mandatory Solana RPC missing",
            );
        };
        let maximum_rpc_age = self
            .config
            .source_max_age_ms
            .get("solana-mainnet-rpc")
            .copied()
            .unwrap_or(5_000);
        if rpc_source.status != bot_domain::SourceStatus::Ready
            || rpc_source.age_ms(state.now_ns) > maximum_rpc_age
        {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "mandatory Solana RPC stale or unavailable",
            );
        }
        let SourceValue::Rpc {
            processed_slot,
            confirmed_slot,
            finalized_slot,
            commitment,
            fork_epoch,
        } = &rpc_source.value
        else {
            return bot_domain::TargetDecision::flat(
                state.version,
                self.config.preferred_funds,
                "mandatory Solana RPC missing",
            );
        };
        let rpc_changed = self.last_rpc_version != Some(rpc_source.version);
        let root_lag = processed_slot.saturating_sub(*finalized_slot) as f64;
        let confirmation_lag = processed_slot.saturating_sub(*confirmed_slot) as f64;
        self.fork_reset = false;
        if rpc_changed {
            if *fork_epoch != self.last_fork_epoch || *processed_slot < self.last_slot {
                self.saltation = 0.0;
                self.score = 0.0;
                self.fork_reset = self.last_rpc_version.is_some();
            }
            let slot_advance = processed_slot.saturating_sub(self.last_slot);
            if self.last_slot > 0 && slot_advance > 0 {
                self.saltation = (*commitment - self.last_commitment).clamp(-1.0, 1.0);
            } else {
                self.saltation *= 0.8;
            }
            self.last_rpc_version = Some(rpc_source.version);
            self.last_slot = *processed_slot;
            self.last_fork_epoch = *fork_epoch;
            self.last_commitment = *commitment;
        }
        self.leader_phase = TAU * (*processed_slot % 32) as f64 / 32.0;
        let inclusion =
            commitment.clamp(0.0, 1.0) / (1.0 + root_lag / 64.0 + confirmation_lag / 16.0);
        if features.spot_changed || features.reference_changed || rpc_changed {
            self.price_direction =
                (100.0 * features.spot_return + 0.04 * features.signed_flow).clamp(-2.0, 2.0);
            self.score = self.config.parameter("slot_gain", 1.3)
                * self.price_direction
                * (0.35 + 0.65 * inclusion)
                * (1.0 + 0.25 * self.saltation)
                * (0.85 + 0.15 * self.leader_phase.cos());
        }
        let predicted_yes_mid =
            (features.kalshi_mid + 0.12 * self.score.tanh()).clamp(1e-6, 1.0 - 1e-6);
        make_catch_up_decision(
            &self.config,
            state,
            predicted_yes_mid,
            self.config.horizons[1],
            ((1.0 - inclusion) * 0.01 + 0.5 * features.dispersion).clamp(0.0, 0.04),
            format!(
                "hybrid slot price_signal={:.5}; processed={processed_slot}; confirmed={confirmed_slot}; finalized={finalized_slot}; fork_epoch={fork_epoch}; inclusion={inclusion:.3}; leader_phase={:.4}; saltation={:.3}; fork_reset={}",
                self.price_direction, self.leader_phase, self.saltation, self.fork_reset
            ),
        )
    }

    fn set_fee_schedule(&mut self, fees: kalshi_runtime::FeeSchedule) {
        self.config.fees = fees;
    }
    fn reset_interval(&mut self) {
        self.features.reset_interval();
        self.last_rpc_version = None;
        self.last_slot = 0;
        self.last_fork_epoch = 0;
        self.last_commitment = 0.0;
        self.saltation = 0.0;
        self.leader_phase = 0.0;
        self.fork_reset = false;
        self.price_direction = 0.0;
        self.score = 0.0;
    }
    fn alpha_digest(&self) -> u64 {
        self.last_rpc_version.unwrap_or_default()
            ^ self.last_slot
            ^ self.last_fork_epoch
            ^ self.last_commitment.to_bits()
            ^ self.saltation.to_bits()
            ^ self.leader_phase.to_bits()
            ^ u64::from(self.fork_reset)
            ^ self.price_direction.to_bits()
            ^ self.score.to_bits()
    }
}
