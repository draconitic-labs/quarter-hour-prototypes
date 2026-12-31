#pragma once

#include "book_kernel.h"
#include "fixed_point.h"
#include "ring_buffer.h"

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace doge {

enum class SourceId : std::uint32_t {
    Coinbase = 1,
    Gemini = 2,
    Kraken = 3,
    BinanceFutures = 4,
    Bybit = 5,
    Pyth = 6,
    Kalshi = 7,
    CfOfficial = 8,
    DogecoinNode = 9
};

enum class EvidenceFamily : std::uint8_t {
    ConstituentSpot,
    Derivative,
    AggregateOracle,
    TradableKalshi,
    OfficialReference,
    NetworkRegime
};

enum class ContractSide : std::uint8_t { Flat = 0, Yes = 1, No = 2 };
enum class TimeInForce : std::uint8_t { ImmediateOrCancel, FillOrKill, GoodTillCanceled };
enum class SemanticAction : std::uint8_t {
    None,
    AcquireYes,
    ReduceYes,
    AcquireNo,
    ReduceNo,
    CancelExposureIncreasing
};

struct SourceDefinition {
    SourceId id{};
    EvidenceFamily family{};
    std::string name;
    std::string url;
    bool enabled{true};
    bool required{false};
    std::uint64_t stale_after_ns{2'000'000'000ULL};
};

struct VenueState {
    SourceDefinition definition;
    doge_book book{};
    std::uint64_t last_arrival_ns{};
    std::uint64_t last_source_ns{};
    std::uint64_t sequence{};
    double signed_trade_flow{};
    double trade_burst{};
    double cancellation_pressure{};
    double basis_log{};
    bool connected{};
    bool sequence_valid{true};
};

struct ReferenceState {
    double level{};
    double drift_per_second{};
    double volatility_per_sqrt_second{0.00015};
    double dispersion{};
    double constituent_agreement{};
    double derivative_lead{};
    double signed_flow{};
    double book_pressure{};
    double jump_score{};
    double official_residual{};
    std::uint64_t arrival_ns{};
    std::array<double, 3> constituent_levels{};
    std::array<double, 3> constituent_weights{};
};

struct KalshiBook {
    doge_book yes_book{}; // bids are executable Yes bids; asks are reconstructed from No bids.
    std::uint64_t arrival_ns{};
    std::uint64_t sequence{};
    std::string ticker;

    [[nodiscard]] double yes_bid() const;
    [[nodiscard]] double yes_ask() const;
    [[nodiscard]] double no_bid() const;
    [[nodiscard]] double no_ask() const;
    [[nodiscard]] double executable_buy(ContractSide side, double quantity,
                                        double *filled = nullptr) const;
    [[nodiscard]] double executable_reduce(ContractSide held_side, double quantity,
                                           double *filled = nullptr) const;
};

struct ContractMetadata {
    std::string series_ticker{"KXDOGE15M"};
    std::string market_ticker;
    std::string rule_version{"CRYPTO15M-current"};
    std::int64_t open_unix_ms{};
    std::int64_t close_unix_ms{};
    double opening_target{};
    double payout_dollars{1.0};
    double quantity_increment{0.01};
    unsigned settlement_decimals{7};
    bool equality_resolves_yes{true};
    bool incomplete_official_data_resolves_no{true};
    std::vector<double> valid_price_grid;
};

struct FairState {
    double yes_probability{0.5};
    double yes_log_odds{};
    double probability_velocity{};
    double probability_acceleration{};
    double boundary_sensitivity{};
    double forecast_stddev{0.08};
    bool defined{};
};

struct ResponseForecast {
    double horizon_seconds{};
    double yes_bid_mean{};
    double yes_bid_stddev{};
    double no_bid_mean{};
    double no_bid_stddev{};
    double fair_log_odds_change{};
    double response_residual{};
};

struct QuantityValue {
    ContractSide side{ContractSide::Flat};
    double quantity{};
    TimeInForce time_in_force{TimeInForce::ImmediateOrCancel};
    double entry_price{};
    double predicted_exit_price{};
    double entry_fee{};
    double exit_fee{};
    double expected_impact{};
    double expected_adverse_movement{};
    double catchup_net_dollars{};
    double settlement_net_dollars{};
    double selected_net_dollars{};
};

struct Target {
    ContractSide side{ContractSide::Flat};
    double quantity{};
    TimeInForce time_in_force{TimeInForce::ImmediateOrCancel};
    double expected_net_dollars{};
    double limit_price{};
    double reduce_limit_price{0.9999};
    std::string reason;
};

struct PositionState {
    ContractSide side{ContractSide::Flat};
    double quantity{};
    double average_entry_price{};
    double realized_net_dollars{};
};

struct OrderRequest {
    SemanticAction action{SemanticAction::None};
    std::string market_ticker;
    ContractSide order_side{ContractSide::Flat};
    double quantity{};
    double price{};
    TimeInForce time_in_force{TimeInForce::ImmediateOrCancel};
    bool reduce_only{};
    std::string client_order_id;
};

struct OrderResult {
    bool accepted{};
    bool definitive{};
    double filled_quantity{};
    double remaining_quantity{};
    double average_price{};
    double fee_dollars{};
    std::string exchange_order_id;
    std::string error;
};

struct DecisionRecord {
    std::uint64_t decision_ns{};
    std::string ticker;
    std::string rule_version;
    double reference{};
    double fair_yes{};
    double yes_bid{};
    double yes_ask{};
    double no_bid{};
    double no_ask{};
    double predicted_yes_bid{};
    double predicted_no_bid{};
    Target target;
    PositionState position;
    std::string action;
    double fill_quantity{};
    double actual_fees{};
    double realized_net{};
};

[[nodiscard]] const char *to_string(ContractSide side);
[[nodiscard]] const char *to_string(TimeInForce tif);
[[nodiscard]] const char *to_string(SemanticAction action);

} // namespace doge
