#pragma once
#include "oracle/state.hpp"

namespace oracle {

class GraphGeometryStrategy final : public Strategy {
public:
    StrategySignal update(const Event& event, const SharedState& state) override;
    const char* name() const override { return "liquidity-graph-geometry"; }
private:
    Ema envelope_fast_{0.42}, envelope_slow_{0.08}, tension_fast_{0.35}, tension_slow_{0.06};
    Derivative envelope_velocity_, tension_velocity_, curvature_;
    double previous_route_winner_{0.0};
    double holonomy_memory_{0.0};
    int previous_sign_{0};
};

}  // namespace oracle
