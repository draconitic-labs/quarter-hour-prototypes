#pragma once

#include "doge/types.hpp"
#include <cstddef>
#include <string>
#include <vector>

namespace doge {

struct EngineConfig {
    bool live_sources{false};
    bool live_execution{false};
    bool console_ui{true};
    std::string kalshi_api_base{"https://external-api.kalshi.com/trade-api/v2"};
    std::string kalshi_ws_url{"wss://external-api-ws.kalshi.com/trade-api/ws/v2"};
    std::string kalshi_key_id;
    std::string kalshi_private_key_path;
    std::string pyth_url;
    std::string pyth_token;
    std::string record_path{"decisions.ndjson"};
    std::string market_ticker;
    double allocated_cash{50.0};
    double operator_max_contracts{10.0};
    double quantity_increment{0.01};
    double decision_numerical_epsilon{0.000001};
    double assumed_one_way_latency_ms{55.0};
    double taker_fee_multiplier{0.07};
    double maker_fee_multiplier{0.0};
    std::size_t source_ring_capacity{8192};
    std::vector<SourceDefinition> sources;
};

[[nodiscard]] EngineConfig default_config();
[[nodiscard]] EngineConfig load_config(const std::string &path);
void apply_environment(EngineConfig &config);

} // namespace doge
