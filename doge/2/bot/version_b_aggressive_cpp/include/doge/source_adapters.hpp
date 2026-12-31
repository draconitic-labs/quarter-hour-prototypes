#pragma once
#include "doge/types.hpp"
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>
namespace doge {
struct ParsedBatch { std::vector<doge_event> events; bool snapshot{}; bool sequence_gap{}; std::string error; };
class SourceAdapters {
public:
    [[nodiscard]] static std::vector<std::string> subscriptions(SourceId source,const std::string&market_ticker={});
    [[nodiscard]] static ParsedBatch parse(SourceId source,std::string_view payload,std::uint64_t arrival_ns);
};
}
