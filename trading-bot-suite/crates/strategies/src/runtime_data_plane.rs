//! Runtime binding between one profile-owned ingress plane and one frozen core.
//!
//! This registry deliberately owns concrete core values rather than a cosmetic
//! strategy identifier. Core-specific primitive construction remains explicit
//! in each adapter; a generic payload can never be passed directly to math.

use market_data::{ConsistentEngineCut, DataPlaneError, Engine, ProfileDataPlane, ProfileIdentity};

use crate::production::CoreError;
use crate::production::binding;
use crate::production::bindings::CoreBinding;
use crate::production::btc_dual_clock::DualClockCore;
use crate::production::btc_execution::BtcExecutionCore;
use crate::production::btc_family_fusion::FamilyFusionCore;
use crate::production::btc_incremental::IncrementalCore;
use crate::production::btc_odds::BtcOddsCore;
use crate::production::btc_reference::BtcReferenceCore;
use crate::production::doge_lean::DogeLeanCore;
use crate::production::sol_graph::SolGraphCore;
use crate::production::sol_imitation::SolImitationCore;
use crate::production::sol_slot::SolSlotCore;
use crate::production::sol_transfer::SolTransferCore;
use crate::stream_adapters::{
    AdapterRuntimeState, EngineEvaluation, IncreaseReadiness, StreamAdapterError,
    evaluate_cut_with_state,
};

#[derive(Debug, Clone)]
pub enum ConcreteProductionCore {
    BtcIncrementalState(Box<IncrementalCore>),
    BtcDualClock(Box<DualClockCore>),
    BtcExecutionOwner(Box<BtcExecutionCore>),
    BtcFamilyFusion(Box<FamilyFusionCore>),
    BtcOddsCatchup(Box<BtcOddsCore>),
    BtcReferenceDislocation(Box<BtcReferenceCore>),
    DogeLeanForecaster(Box<DogeLeanCore>),
    SolCorrectedTransfer(Box<SolTransferCore>),
    SolHybridSlot(Box<SolSlotCore>),
    SolLiquidityGraph(Box<SolGraphCore>),
    SolOracleImitation(Box<SolImitationCore>),
}

impl ConcreteProductionCore {
    pub fn new(engine: Engine) -> Result<Self, CoreError> {
        Ok(match engine {
            Engine::BtcLatencyRescue
            | Engine::DogeAggressiveExtremum
            | Engine::SolFlowExhaustion => return Err(CoreError::Inactive),
            Engine::BtcIncrementalState => Self::BtcIncrementalState(Box::default()),
            Engine::BtcDualClock => Self::BtcDualClock(Box::default()),
            Engine::BtcExecutionOwner => Self::BtcExecutionOwner(Box::default()),
            Engine::BtcFamilyFusion => Self::BtcFamilyFusion(Box::default()),
            Engine::BtcOddsCatchup => Self::BtcOddsCatchup(Box::default()),
            Engine::BtcReferenceDislocation => Self::BtcReferenceDislocation(Box::default()),
            Engine::DogeLeanForecaster => Self::DogeLeanForecaster(Box::new(DogeLeanCore::new()?)),
            Engine::SolCorrectedTransfer => Self::SolCorrectedTransfer(Box::default()),
            Engine::SolHybridSlot => Self::SolHybridSlot(Box::default()),
            Engine::SolLiquidityGraph => Self::SolLiquidityGraph(Box::default()),
            Engine::SolOracleImitation => Self::SolOracleImitation(Box::default()),
        })
    }

    #[must_use]
    pub const fn engine(&self) -> Engine {
        match self {
            Self::BtcIncrementalState(_) => Engine::BtcIncrementalState,
            Self::BtcDualClock(_) => Engine::BtcDualClock,
            Self::BtcExecutionOwner(_) => Engine::BtcExecutionOwner,
            Self::BtcFamilyFusion(_) => Engine::BtcFamilyFusion,
            Self::BtcOddsCatchup(_) => Engine::BtcOddsCatchup,
            Self::BtcReferenceDislocation(_) => Engine::BtcReferenceDislocation,
            Self::DogeLeanForecaster(_) => Engine::DogeLeanForecaster,
            Self::SolCorrectedTransfer(_) => Engine::SolCorrectedTransfer,
            Self::SolHybridSlot(_) => Engine::SolHybridSlot,
            Self::SolLiquidityGraph(_) => Engine::SolLiquidityGraph,
            Self::SolOracleImitation(_) => Engine::SolOracleImitation,
        }
    }
}

#[derive(Debug)]
pub struct ProductionProfileRuntime {
    binding: &'static CoreBinding,
    data_plane: ProfileDataPlane,
    core: ConcreteProductionCore,
    adapter_state: AdapterRuntimeState,
}

impl ProductionProfileRuntime {
    pub fn new(engine: Engine) -> Result<Self, RuntimeBindingError> {
        reject_selected_executable_leg_engine(engine)?;
        let data_plane = ProfileDataPlane::new(engine)?;
        Self::from_data_plane(engine, data_plane)
    }

    pub fn new_with_active_conditionals(
        engine: Engine,
        active_conditionals: impl IntoIterator<Item = &'static str>,
    ) -> Result<Self, RuntimeBindingError> {
        reject_selected_executable_leg_engine(engine)?;
        let data_plane = ProfileDataPlane::with_active_conditionals(engine, active_conditionals)?;
        Self::from_data_plane(engine, data_plane)
    }

    fn from_data_plane(
        engine: Engine,
        data_plane: ProfileDataPlane,
    ) -> Result<Self, RuntimeBindingError> {
        reject_selected_executable_leg_engine(engine)?;
        let core = ConcreteProductionCore::new(engine)?;
        let binding = binding(data_plane.profile().engine_id)?;
        if binding.engine_id != data_plane.profile().engine_id || core.engine() != engine {
            return Err(RuntimeBindingError::BindingMismatch);
        }
        Ok(Self {
            binding,
            data_plane,
            core,
            adapter_state: AdapterRuntimeState::default(),
        })
    }

    #[must_use]
    pub const fn binding(&self) -> &'static CoreBinding {
        self.binding
    }

    #[must_use]
    pub const fn profile(&self) -> ProfileIdentity {
        self.data_plane.profile()
    }

    #[must_use]
    pub const fn core(&self) -> &ConcreteProductionCore {
        &self.core
    }

    #[must_use]
    pub const fn core_mut(&mut self) -> &mut ConcreteProductionCore {
        &mut self.core
    }

    #[must_use]
    pub const fn data_plane(&self) -> &ProfileDataPlane {
        &self.data_plane
    }

    #[must_use]
    pub const fn data_plane_mut(&mut self) -> &mut ProfileDataPlane {
        &mut self.data_plane
    }

    pub fn prepare_cut(&self, cut_ns: u64) -> Result<ConsistentEngineCut, DataPlaneError> {
        self.data_plane.prepare_cut(cut_ns)
    }

    pub fn commit_cut(&mut self, cut: ConsistentEngineCut) -> Result<(), DataPlaneError> {
        self.data_plane.commit_cut(cut)
    }

    /// Evaluate and commit one consistent cut transactionally.  Neither the
    /// concrete mathematical owner nor the data plane advances if typed
    /// decoding or core evaluation fails.
    pub fn evaluate_and_commit(
        &mut self,
        cut: ConsistentEngineCut,
    ) -> Result<EngineEvaluation, RuntimeBindingError> {
        let mut staged_core = self.core.clone();
        let mut staged_adapter_state = self.adapter_state.clone();
        let evaluation =
            evaluate_cut_with_state(&mut staged_core, &cut, &mut staged_adapter_state)?;
        if evaluation.readiness == IncreaseReadiness::InvalidMandatoryTruth
            && evaluation.invalid_contracts.is_empty()
        {
            // The mathematical owner committed a generation-reset warming
            // transition but consumed no adapter-derived recurrence. Keep the
            // new generation marker while discarding those unconsumed derived
            // revisions so the first strictly newer cut can bind fresh v1
            // parents at its own admission time.
            staged_adapter_state.retain_generation_without_revisions(cut.contract_generation);
        }
        self.data_plane.commit_cut(cut)?;
        self.core = staged_core;
        self.adapter_state = staged_adapter_state;
        Ok(evaluation)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimeBindingError {
    #[error("selected executable-leg engine {0:?} cannot construct a frozen production runtime")]
    SelectedExecutableLegOwned(Engine),
    #[error("production data-plane construction failed: {0}")]
    DataPlane(#[from] DataPlaneError),
    #[error("production mathematical core construction failed: {0}")]
    Core(#[from] CoreError),
    #[error("production core, profile and freeze binding disagree")]
    BindingMismatch,
    #[error("production stream adapter failed: {0}")]
    Adapter(#[from] StreamAdapterError),
}

#[must_use]
pub const fn is_selected_executable_leg_engine(engine: Engine) -> bool {
    matches!(
        engine,
        Engine::BtcLatencyRescue | Engine::DogeAggressiveExtremum | Engine::SolFlowExhaustion
    )
}

fn reject_selected_executable_leg_engine(engine: Engine) -> Result<(), RuntimeBindingError> {
    if is_selected_executable_leg_engine(engine) {
        Err(RuntimeBindingError::SelectedExecutableLegOwned(engine))
    } else {
        Ok(())
    }
}

#[must_use]
pub const fn all_runtime_engines() -> [Engine; 11] {
    [
        Engine::BtcIncrementalState,
        Engine::BtcDualClock,
        Engine::BtcExecutionOwner,
        Engine::BtcFamilyFusion,
        Engine::BtcOddsCatchup,
        Engine::BtcReferenceDislocation,
        Engine::DogeLeanForecaster,
        Engine::SolCorrectedTransfer,
        Engine::SolHybridSlot,
        Engine::SolLiquidityGraph,
        Engine::SolOracleImitation,
    ]
}
