#include "doge/config.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <fstream>

namespace doge {
namespace {
std::string trim(std::string value) {
    auto nonspace = [](unsigned char c) { return !std::isspace(c); };
    value.erase(value.begin(), std::find_if(value.begin(), value.end(), nonspace));
    value.erase(std::find_if(value.rbegin(), value.rend(), nonspace).base(), value.end());
    if (value.size() >= 2 && ((value.front() == '"' && value.back() == '"') ||
                              (value.front() == '\'' && value.back() == '\''))) {
        value = value.substr(1, value.size() - 2);
    }
    return value;
}

bool as_bool(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value == "1" || value == "true" || value == "yes" || value == "on";
}

void set_value(EngineConfig &c, const std::string &key, const std::string &value) {
    if (key == "live_sources") c.live_sources = as_bool(value);
    else if (key == "live_execution") c.live_execution = as_bool(value);
    else if (key == "console_ui") c.console_ui = as_bool(value);
    else if (key == "kalshi_api_base") c.kalshi_api_base = value;
    else if (key == "kalshi_ws_url") c.kalshi_ws_url = value;
    else if (key == "kalshi_key_id") c.kalshi_key_id = value;
    else if (key == "kalshi_private_key_path") c.kalshi_private_key_path = value;
    else if (key == "pyth_url") c.pyth_url = value;
    else if (key == "pyth_token") c.pyth_token = value;
    else if (key == "record_path") c.record_path = value;
    else if (key == "market_ticker") c.market_ticker = value;
    else if (key == "allocated_cash") c.allocated_cash = std::stod(value);
    else if (key == "operator_max_contracts") c.operator_max_contracts = std::stod(value);
    else if (key == "quantity_increment") c.quantity_increment = std::stod(value);
    else if (key == "assumed_one_way_latency_ms") c.assumed_one_way_latency_ms = std::stod(value);
    else if (key == "taker_fee_multiplier") c.taker_fee_multiplier = std::stod(value);
    else if (key == "maker_fee_multiplier") c.maker_fee_multiplier = std::stod(value);
}
}

EngineConfig default_config() {
    EngineConfig c;
    c.pyth_url = "https://hermes.pyth.network";
    c.sources = {
        {SourceId::Coinbase, EvidenceFamily::ConstituentSpot, "Coinbase DOGE-USD", "wss://advanced-trade-ws.coinbase.com", true, true, 2'000'000'000ULL},
        {SourceId::Gemini, EvidenceFamily::ConstituentSpot, "Gemini DOGEUSD", "wss://ws.gemini.com", true, true, 2'000'000'000ULL},
        {SourceId::Kraken, EvidenceFamily::ConstituentSpot, "Kraken DOGE/USD", "wss://ws.kraken.com/v2", true, true, 2'000'000'000ULL},
        {SourceId::BinanceFutures, EvidenceFamily::Derivative, "Binance DOGEUSDT perpetual", "wss://fstream.binance.com/ws", true, false, 1'000'000'000ULL},
        {SourceId::Bybit, EvidenceFamily::Derivative, "Bybit DOGEUSDT perpetual", "wss://stream.bybit.com/v5/public/linear", true, false, 1'000'000'000ULL},
        {SourceId::Pyth, EvidenceFamily::AggregateOracle, "Pyth DOGE/USD", c.pyth_url, true, false, 4'000'000'000ULL},
        {SourceId::Kalshi, EvidenceFamily::TradableKalshi, "Kalshi KXDOGE15M", c.kalshi_ws_url, true, true, 3'000'000'000ULL},
        {SourceId::CfOfficial, EvidenceFamily::OfficialReference, "CF DOGEUSD_RTI through Kalshi", c.kalshi_ws_url, false, false, 3'000'000'000ULL}
    };
    return c;
}

EngineConfig load_config(const std::string &path) {
    EngineConfig c = default_config();
    std::ifstream input(path);
    std::string line;
    while (std::getline(input, line)) {
        if (auto pos = line.find('#'); pos != std::string::npos) line.resize(pos);
        const auto equal = line.find('=');
        if (equal == std::string::npos) continue;
        const auto key = trim(line.substr(0, equal));
        const auto value = trim(line.substr(equal + 1));
        if (!key.empty()) set_value(c, key, value);
    }
    return c;
}

void apply_environment(EngineConfig &c) {
    struct Pair { const char *environment; const char *key; };
    const Pair pairs[] = {
        {"DOGE_LIVE_SOURCES", "live_sources"},
        {"DOGE_LIVE_EXECUTION", "live_execution"},
        {"DOGE_KALSHI_API_BASE", "kalshi_api_base"},
        {"DOGE_KALSHI_WS_URL", "kalshi_ws_url"},
        {"DOGE_KALSHI_KEY_ID", "kalshi_key_id"},
        {"DOGE_KALSHI_PRIVATE_KEY_PATH", "kalshi_private_key_path"},
        {"DOGE_PYTH_URL", "pyth_url"},
        {"DOGE_PYTH_TOKEN", "pyth_token"},
        {"DOGE_MARKET_TICKER", "market_ticker"},
        {"DOGE_ALLOCATED_CASH", "allocated_cash"},
        {"DOGE_OPERATOR_MAX_CONTRACTS", "operator_max_contracts"}
    };
    for (const auto &p : pairs) if (const char *v = std::getenv(p.environment)) set_value(c, p.key, v);
}

} // namespace doge
