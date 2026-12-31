#pragma once

#include "oracle/event.hpp"
#include "oracle/math.hpp"

#include <array>
#include <cstdint>
#include <map>
#include <string>

namespace oracle {

struct QuoteBook {
    double yes_bid{0.49};
    double yes_ask{0.51};
    double no_bid{0.49};
    double no_ask{0.51};
    double yes_bid_qty{0.0};
    double yes_ask_qty{0.0};
    double no_bid_qty{0.0};
    double no_ask_qty{0.0};

    double yes_mid() const { return 0.5 * (yes_bid + yes_ask); }
    double no_mid() const { return 0.5 * (no_bid + no_ask); }
    double yes_spread() const { return std::max(0.0, yes_ask - yes_bid); }
    double no_spread() const { return std::max(0.0, no_ask - no_bid); }
};

struct SharedState {
    std::uint64_t event_count{0};
    std::uint64_t recv_ns{0};
    std::uint64_t source_ns{0};
    std::uint64_t slot{0};
    std::uint64_t root{0};
    std::string leader{"unknown"};
    std::string commitment{"processed"};

    double native_price{150.0};
    double cex_price{150.0};
    double benchmark_price{150.0};
    double oracle_price{150.0};
    double stablecoin_basis{0.0};
    double oracle_confidence{0.0};

    double buy_flow{0.0};
    double sell_flow{0.0};
    double liquidation_buy{0.0};
    double liquidation_sell{0.0};
    double account_conflict{0.0};
    double priority_fee{0.0};
    double compute_pressure{0.0};
    double inclusion_probability{0.5};
    double leader_quality{0.5};
    double route_a{0.0};
    double route_b{0.0};
    double route_c{0.0};
    double route_d{0.0};
    double cycle_tension{0.0};
    double transport_pressure{0.0};
    double sheaf_defect{0.0};
    double tick_cross{0.0};
    double bin_cross{0.0};
    double fork_transition{0.0};
    double slot_phase{0.0};
    std::array<double, 3> commitment_belief{0.75, 0.20, 0.05};
    QuoteBook book;

    // The live controller trades Kalshi odds. These fields describe the executable
    // surface and settlement geometry without making archive output a dependency.
    double trade_quantity{1.0};
    double fee_cost{0.0};
    double slippage_cost{0.0};
    double queue_cost{0.0};
    double round_trip_cost{0.0};
    bool has_future_yes_bid{false};
    bool has_future_no_bid{false};
    double future_yes_bid{0.0};
    double future_no_bid{0.0};

    double seconds_remaining{900.0};
    double market_duration_seconds{900.0};
    std::string settlement_mode{"point"};
    double settlement_threshold{0.0};
    double settlement_value{150.0};
    double observations_total{0.0};
    double observations_remaining{0.0};
    double running_sum{0.0};
    double running_mean{0.0};
    double required_remaining_mean{0.0};

    double previous_native{150.0};
    double previous_cex{150.0};
    double previous_benchmark{150.0};
    double previous_kalshi{0.5};
    double native_return{0.0};
    double cex_return{0.0};
    double benchmark_return{0.0};
    double kalshi_return{0.0};

    double reference_price() const {
        if (benchmark_price > 0.0) return benchmark_price;
        if (oracle_price > 0.0) return oracle_price;
        if (cex_price > 0.0) return cex_price;
        return native_price;
    }

    double explicit_execution_cost() const {
        if (round_trip_cost > 0.0) return round_trip_cost;
        return std::max(0.0, fee_cost) + std::max(0.0, slippage_cost) +
               std::max(0.0, queue_cost);
    }

    void update(const Event& e) {
        ++event_count;
        recv_ns = e.uinteger("recv_ns", recv_ns == 0 ? wall_now_ns() : recv_ns);
        source_ns = e.uinteger("source_ns", source_ns);
        slot = e.uinteger("slot", slot);
        root = e.uinteger("root", root);
        if (e.has("leader")) leader = e.get("leader");
        if (e.has("commitment")) commitment = e.get("commitment");

        previous_native = native_price;
        previous_cex = cex_price;
        previous_benchmark = benchmark_price;
        previous_kalshi = book.yes_mid();

        const auto kind = e.get("kind");
        const auto lane = e.get("lane");
        const double price = e.number("price", 0.0);
        if (price > 0.0) {
            if (lane == "native" || kind == "native_price" || kind == "swap") native_price = price;
            else if (lane == "cex" || kind == "cex_price" || kind == "trade") cex_price = price;
            else if (lane == "benchmark" || kind == "benchmark") benchmark_price = price;
            else if (lane == "oracle" || kind == "oracle") oracle_price = price;
        }

        const bool yes_bid_updated = e.has("yes_bid");
        const bool yes_ask_updated = e.has("yes_ask");
        const bool no_bid_updated = e.has("no_bid");
        const bool no_ask_updated = e.has("no_ask");
        if (yes_bid_updated) book.yes_bid = clamp(e.number("yes_bid"), 0.0, 1.0);
        if (yes_ask_updated) book.yes_ask = clamp(e.number("yes_ask"), 0.0, 1.0);
        if (no_bid_updated) book.no_bid = clamp(e.number("no_bid"), 0.0, 1.0);
        if (no_ask_updated) book.no_ask = clamp(e.number("no_ask"), 0.0, 1.0);
        // Kalshi's binary book can be represented through one YES book. Derive the
        // complementary NO surface only when the source did not supply it explicitly.
        if ((yes_bid_updated || yes_ask_updated) && !no_bid_updated && !no_ask_updated) {
            book.no_bid = clamp(1.0 - book.yes_ask, 0.0, 1.0);
            book.no_ask = clamp(1.0 - book.yes_bid, 0.0, 1.0);
        }
        if (e.has("yes_bid_qty")) book.yes_bid_qty = std::max(0.0, e.number("yes_bid_qty"));
        if (e.has("yes_ask_qty")) book.yes_ask_qty = std::max(0.0, e.number("yes_ask_qty"));
        if (e.has("no_bid_qty")) book.no_bid_qty = std::max(0.0, e.number("no_bid_qty"));
        if (e.has("no_ask_qty")) book.no_ask_qty = std::max(0.0, e.number("no_ask_qty"));

        if (kind == "flow" || kind == "trade" || kind == "swap" || kind == "liquidation") {
            const double mark = std::max(0.0, e.number("mark", e.number("qty", 1.0)));
            const auto side = e.get("side");
            if (side == "buy") buy_flow += mark;
            if (side == "sell") sell_flow += mark;
            if (kind == "liquidation" && side == "buy") liquidation_buy += mark;
            if (kind == "liquidation" && side == "sell") liquidation_sell += mark;
        }

        if (e.has("account_conflict")) account_conflict = e.number("account_conflict");
        if (e.has("priority_fee")) priority_fee = e.number("priority_fee");
        if (e.has("compute_pressure")) compute_pressure = e.number("compute_pressure");
        if (e.has("inclusion_probability")) inclusion_probability = clamp(e.number("inclusion_probability"), 0.0, 1.0);
        if (e.has("leader_quality")) leader_quality = clamp(e.number("leader_quality"), 0.0, 1.0);
        if (e.has("route_a")) route_a = e.number("route_a");
        if (e.has("route_b")) route_b = e.number("route_b");
        if (e.has("route_c")) route_c = e.number("route_c");
        if (e.has("route_d")) route_d = e.number("route_d");
        if (e.has("cycle_tension")) cycle_tension = e.number("cycle_tension");
        if (e.has("transport_pressure")) transport_pressure = e.number("transport_pressure");
        if (e.has("sheaf_defect")) sheaf_defect = e.number("sheaf_defect");
        if (e.has("tick_cross")) tick_cross = e.number("tick_cross"); else tick_cross *= 0.65;
        if (e.has("bin_cross")) bin_cross = e.number("bin_cross"); else bin_cross *= 0.65;
        if (e.has("fork_transition")) fork_transition = e.number("fork_transition"); else fork_transition *= 0.65;
        if (e.has("stablecoin_basis")) stablecoin_basis = e.number("stablecoin_basis");
        if (e.has("oracle_confidence")) oracle_confidence = e.number("oracle_confidence");
        if (e.has("slot_phase")) slot_phase = clamp(e.number("slot_phase"), 0.0, 1.0);
        else if (recv_ns > 0) slot_phase = static_cast<double>(recv_ns % 400000000ULL) / 400000000.0;

        if (e.has("trade_quantity")) trade_quantity = std::max(0.0, e.number("trade_quantity"));
        if (e.has("fee_cost")) fee_cost = std::max(0.0, e.number("fee_cost"));
        if (e.has("slippage_cost")) slippage_cost = std::max(0.0, e.number("slippage_cost"));
        if (e.has("queue_cost")) queue_cost = std::max(0.0, e.number("queue_cost"));
        if (e.has("round_trip_cost")) round_trip_cost = std::max(0.0, e.number("round_trip_cost"));
        if (e.has("future_yes_bid")) {
            future_yes_bid = clamp(e.number("future_yes_bid"), 0.0, 1.0);
            has_future_yes_bid = true;
        }
        if (e.has("future_no_bid")) {
            future_no_bid = clamp(e.number("future_no_bid"), 0.0, 1.0);
            has_future_no_bid = true;
        }
        if (e.get("clear_future_bids") == "true") {
            has_future_yes_bid = false;
            has_future_no_bid = false;
        }

        if (e.has("seconds_remaining")) seconds_remaining = std::max(0.0, e.number("seconds_remaining"));
        if (e.has("market_duration_seconds")) market_duration_seconds = std::max(1e-6, e.number("market_duration_seconds"));
        if (e.has("settlement_mode")) settlement_mode = e.get("settlement_mode");
        if (e.has("settlement_threshold")) settlement_threshold = e.number("settlement_threshold");
        if (e.has("settlement_value")) settlement_value = e.number("settlement_value");
        else if (benchmark_price > 0.0) settlement_value = benchmark_price;
        if (e.has("observations_total")) observations_total = std::max(0.0, e.number("observations_total"));
        if (e.has("observations_remaining")) observations_remaining = std::max(0.0, e.number("observations_remaining"));
        if (e.has("running_sum")) running_sum = e.number("running_sum");
        if (e.has("running_mean")) running_mean = e.number("running_mean");
        if (e.has("required_remaining_mean")) required_remaining_mean = e.number("required_remaining_mean");

        if (e.has("p_processed")) commitment_belief[0] = e.number("p_processed");
        if (e.has("p_confirmed")) commitment_belief[1] = e.number("p_confirmed");
        if (e.has("p_rooted")) commitment_belief[2] = e.number("p_rooted");
        const double belief_sum = std::max(1e-12, commitment_belief[0] + commitment_belief[1] + commitment_belief[2]);
        for (auto& probability : commitment_belief) probability = clamp(probability / belief_sum, 0.0, 1.0);

        native_return = previous_native > 0.0 ? std::log(native_price / previous_native) : 0.0;
        cex_return = previous_cex > 0.0 ? std::log(cex_price / previous_cex) : 0.0;
        benchmark_return = previous_benchmark > 0.0 ? std::log(benchmark_price / previous_benchmark) : 0.0;
        const auto now_kalshi = book.yes_mid();
        kalshi_return = previous_kalshi > 0.0 && now_kalshi > 0.0
                            ? safe_logit(now_kalshi) - safe_logit(previous_kalshi)
                            : 0.0;
    }
};

struct StrategySignal {
    // Strategy-specific evidence. The odds controller converts this into the
    // production Kalshi target; confidence never acts as a permission gate.
    double signed_target{0.0};
    double confidence{0.0};
    double directional_score{0.0};
    double exhaustion{0.0};
    double reversal{0.0};
    double resumed_leg{0.0};
    double horizon_seconds{1.0};

    double predicted_yes_bid{0.0};
    double predicted_no_bid{0.0};
    double yes_edge{0.0};
    double no_edge{0.0};
    double leader_residual{0.0};
    double boundary_sensitivity{1.0};
    std::map<std::string, double> diagnostics;
};

class Strategy {
public:
    virtual ~Strategy() = default;
    virtual StrategySignal update(const Event& event, const SharedState& state) = 0;
    virtual const char* name() const = 0;
};

}  // namespace oracle
