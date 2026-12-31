#pragma once
#include "doge/config.hpp"
#include "doge/types.hpp"
#include <vector>
namespace doge {
class AggressiveDecisionEngine {
public:
    explicit AggressiveDecisionEngine(EngineConfig config):config_(std::move(config)){}
    void set_quantity_increment(double increment){if(increment>0.0)config_.quantity_increment=increment;}
    [[nodiscard]] std::vector<QuantityValue> enumerate(ContractSide side,const FairState&,const std::vector<ResponseForecast>&,const KalshiBook&)const;
    [[nodiscard]] Target choose(const FairState&,const std::vector<ResponseForecast>&,const KalshiBook&,const PositionState&,double change_score)const;
private:
    [[nodiscard]] double adverse_cost(const FairState&,double horizon,double quantity)const;
    EngineConfig config_;
};
}
