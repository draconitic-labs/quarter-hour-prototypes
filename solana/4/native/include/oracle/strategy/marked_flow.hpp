#pragma once
#include "oracle/state.hpp"

namespace oracle {

class MarkedFlowStrategy final : public Strategy {
public:
    StrategySignal update(const Event& event, const SharedState& state) override;
    const char* name() const override { return "marked-flow-exhaustion"; }
private:
    DecayedIntensity native_buy_{2.3}, native_sell_{2.3}, cex_buy_{2.8}, cex_sell_{2.8};
    DecayedIntensity kalshi_up_{3.4}, kalshi_down_{3.4}, liquidation_buy_{1.6}, liquidation_sell_{1.6};
    Ema impact_fast_{0.35}, impact_slow_{0.06};
    Derivative imbalance_velocity_, price_velocity_;
    double previous_imbalance_{0.0};
    int previous_sign_{0};
};

}  // namespace oracle
