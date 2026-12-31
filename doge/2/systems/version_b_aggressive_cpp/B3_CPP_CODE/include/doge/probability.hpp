#pragma once
#include "doge/settlement.hpp"
#include "doge/types.hpp"
namespace doge {
class AggressiveProbabilityModel {
public:
    [[nodiscard]] FairState evaluate(const ReferenceState &reference,
                                     const SettlementGeometry &settlement,
                                     const ContractMetadata &metadata,
                                     std::int64_t now_unix_ms);
private:
    double previous_probability_{0.5};
    double previous_velocity_{};
    std::uint64_t previous_arrival_ns_{};
};
}
