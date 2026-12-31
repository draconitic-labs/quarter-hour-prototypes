#pragma once

#include "oracle/event.hpp"
#include "oracle/math.hpp"
#include "oracle/odds_controller.hpp"
#include "oracle/state.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iomanip>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oracle {

enum class Side { Yes, No };
enum class Action { Buy, Sell };
enum class ExecutionMode { Paper, Reconciled };

inline const char* side_name(Side side) { return side == Side::Yes ? "YES" : "NO"; }
inline const char* action_name(Action action) { return action == Action::Buy ? "BUY" : "SELL"; }
inline const char* execution_mode_name(ExecutionMode mode) {
    return mode == ExecutionMode::Paper ? "paper" : "reconciled";
}

inline ExecutionMode parse_execution_mode(std::string_view value) {
    if (value == "paper") return ExecutionMode::Paper;
    if (value == "reconciled") return ExecutionMode::Reconciled;
    throw std::invalid_argument("execution mode must be paper or reconciled");
}

inline std::optional<Side> parse_side(std::string_view value) {
    if (value == "YES" || value == "yes" || value == "Yes") return Side::Yes;
    if (value == "NO" || value == "no" || value == "No") return Side::No;
    return std::nullopt;
}

inline std::optional<Action> parse_action(std::string_view value) {
    if (value == "BUY" || value == "buy" || value == "Buy") return Action::Buy;
    if (value == "SELL" || value == "sell" || value == "Sell") return Action::Sell;
    return std::nullopt;
}

inline bool is_execution_control_event(const Event& event) {
    const std::string kind = event.get("kind");
    return kind == "order_intent" || kind == "order_rendered" || kind == "order_submitted" ||
           kind == "order_ack" || kind == "order_update" || kind == "order_rejected" ||
           kind == "order_canceled" || kind == "order_cancelled" || kind == "order_expired" ||
           kind == "order_terminal" || kind == "fill" || kind == "position_snapshot" ||
           kind == "portfolio_position" || kind == "bridge_retry" || kind == "bridge_error" ||
           kind == "lifecycle_audit" || kind.rfind("execution_", 0) == 0;
}

inline bool is_noncausal_teacher_event(const Event& event) {
    return event.get("kind") == "teacher_target";
}

inline bool resets_projection(const Event& event) {
    const std::string kind = event.get("kind");
    const std::string status = event.get("status");
    return kind == "order_rejected" || kind == "order_canceled" || kind == "order_cancelled" ||
           kind == "order_expired" || kind == "order_terminal" || kind == "bridge_error" ||
           status == "rejected" || status == "canceled" || status == "cancelled" ||
           status == "expired" || status == "failed";
}

struct OrderIntent {
    std::uint64_t intent_seq{0};
    std::uint64_t recv_ns{0};
    std::uint64_t origin_seq{0};
    std::string strategy;
    std::string ticker;
    std::string transition_group;
    std::string thesis_id;
    Side side{Side::Yes};
    Action action{Action::Buy};
    double quantity{0.0};
    double reference_price{0.0};
    std::string reason;

    Event as_event() const {
        Event event;
        event.fields = {
            {"kind", "order_intent"},
            {"seq", std::to_string(intent_seq)},
            {"intent_seq", std::to_string(intent_seq)},
            {"recv_ns", std::to_string(recv_ns)},
            {"origin_seq", std::to_string(origin_seq)},
            {"strategy", strategy},
            {"ticker", ticker},
            {"transition_group", transition_group},
            {"thesis_id", thesis_id},
            {"side", side_name(side)},
            {"action", action_name(action)},
            {"quantity", format_double(quantity)},
            {"reference_price", format_double(reference_price)},
            {"reason", reason},
        };
        return event;
    }
};

struct FillResult {
    double fill_price{0.0};
    double fee{0.0};
    double slippage{0.0};
    double executed_quantity{0.0};
};

class Inventory {
public:
    double yes_qty{0.0};
    double no_qty{0.0};
    double yes_avg{0.0};
    double no_avg{0.0};
    double cash{0.0};
    double realized_pnl{0.0};
    double fees_paid{0.0};

    FillResult apply_fill(Side side, Action action, double requested_quantity, double fill_price,
                          double explicit_fee = 0.0) {
        if (!std::isfinite(requested_quantity) || !std::isfinite(fill_price) ||
            !std::isfinite(explicit_fee)) {
            throw std::invalid_argument("non-finite execution value");
        }
        const bool buy = action == Action::Buy;
        const bool yes = side == Side::Yes;
        double quantity = std::max(0.0, requested_quantity);
        double& held = yes ? yes_qty : no_qty;
        double& average = yes ? yes_avg : no_avg;
        if (!buy) quantity = std::min(quantity, held);
        const double price = clamp(fill_price, 0.0, 1.0);
        const double fee = std::max(0.0, explicit_fee);
        const double notional = quantity * price;
        if (buy) {
            const double new_quantity = held + quantity;
            average = new_quantity > 0.0 ? (average * held + price * quantity) / new_quantity : 0.0;
            held = new_quantity;
            cash -= notional + fee;
        } else {
            realized_pnl += quantity * (price - average) - fee;
            held -= quantity;
            if (held <= 1e-12) {
                held = 0.0;
                average = 0.0;
            }
            cash += notional - fee;
        }
        fees_paid += fee;
        return {price, fee, 0.0, quantity};
    }

    FillResult apply_paper(const OrderIntent& intent, const QuoteBook& book, double fee_rate,
                           double slippage) {
        const bool buy = intent.action == Action::Buy;
        const bool yes = intent.side == Side::Yes;
        const double raw_price = yes ? (buy ? book.yes_ask : book.yes_bid)
                                     : (buy ? book.no_ask : book.no_bid);
        const double fill_price = clamp(raw_price + (buy ? slippage : -slippage), 0.0, 1.0);
        const double executable_quantity = buy ? std::max(0.0, intent.quantity)
                                               : std::min(std::max(0.0, intent.quantity),
                                                          yes ? yes_qty : no_qty);
        const double fee = executable_quantity * fill_price * std::max(0.0, fee_rate);
        auto result = apply_fill(intent.side, intent.action, executable_quantity, fill_price, fee);
        result.slippage = std::abs(fill_price - raw_price);
        return result;
    }

    void set_snapshot(const Event& event) {
        yes_qty = std::max(0.0, event.number("yes_qty", yes_qty));
        no_qty = std::max(0.0, event.number("no_qty", no_qty));
        yes_avg = clamp(event.number("yes_avg", yes_qty > 0.0 ? yes_avg : 0.0), 0.0, 1.0);
        no_avg = clamp(event.number("no_avg", no_qty > 0.0 ? no_avg : 0.0), 0.0, 1.0);
        if (yes_qty <= 1e-12) yes_avg = 0.0;
        if (no_qty <= 1e-12) no_avg = 0.0;
        if (event.has("cash")) cash = event.number("cash", cash);
        if (event.has("realized_pnl")) realized_pnl = event.number("realized_pnl", realized_pnl);
        if (event.has("fees_paid")) fees_paid = event.number("fees_paid", fees_paid);
    }

    int sign() const {
        if (yes_qty > no_qty + 1e-9) return 1;
        if (no_qty > yes_qty + 1e-9) return -1;
        return 0;
    }

    double signed_qty() const { return yes_qty - no_qty; }
};

struct ControllerConfig {
    double max_position{10.0};
    double minimum_expression{0.0};
    double fee_rate{0.0};
    double paper_slippage{0.001};
    ExecutionMode execution_mode{ExecutionMode::Paper};
};

class TargetController {
public:
    explicit TargetController(ControllerConfig config) : config_(config) {}

    void apply_execution_event(const Event& event) {
        const std::string kind = event.get("kind");
        if (kind == "position_snapshot" || kind == "portfolio_position") {
            inventory_.set_snapshot(event);
            sync_projection_to_inventory();
            if (pending_close_.active && pending_close_.close_inflight) {
                const double authoritative = side_quantity(inventory_, pending_close_.side);
                if (authoritative <= kQuantityEpsilon) {
                    pending_close_.close_inflight = false;
                } else {
                    double& projected = pending_close_.side == Side::Yes ? projected_yes_qty_
                                                                         : projected_no_qty_;
                    projected = 0.0;
                }
            }
            ++reconciliation_epoch_;
            return;
        }
        if (kind == "fill") {
            const auto side = parse_side(event.get("side"));
            const auto action = parse_action(event.get("action"));
            if (side && action) {
                const double quantity = event.number("fill_quantity", event.number("quantity", 0.0));
                const double price = event.number("fill_price", event.number("price", 0.0));
                const double fee = event.number("fee", 0.0);
                if (quantity > 0.0 && price > 0.0) {
                    inventory_.apply_fill(*side, *action, quantity, price, fee);
                }
            }
            if (event.get("status") == "filled" || event.get("terminal") == "true") {
                sync_projection_to_inventory();
                if (pending_close_.active) pending_close_.close_inflight = false;
                ++reconciliation_epoch_;
            }
            return;
        }
        if (resets_projection(event)) {
            sync_projection_to_inventory();
            if (pending_close_.active) pending_close_.close_inflight = false;
            ++reconciliation_epoch_;
        }
    }

    std::vector<OrderIntent> transition(double raw_target, const StrategySignal&, const SharedState& state,
                                        std::uint64_t origin_seq, std::string_view strategy,
                                        std::string_view ticker) {
        double target = clamp(raw_target, -1.0, 1.0);
        if (std::abs(target) > 1e-12 && std::abs(target) < config_.minimum_expression) {
            target = signum(target) * config_.minimum_expression;
        }
        const int desired_sign = static_cast<int>(signum(target));
        const double desired_quantity = std::abs(target) * config_.max_position;
        if (desired_sign != thesis_sign_) {
            thesis_sign_ = desired_sign;
            ++thesis_counter_;
        }
        const std::string thesis = "thesis-" + std::to_string(thesis_counter_) +
                                   (desired_sign > 0 ? "-YES" : desired_sign < 0 ? "-NO" : "-FLAT");
        latest_desired_sign_ = desired_sign;
        latest_desired_quantity_ = desired_quantity;
        latest_thesis_ = thesis;

        if (config_.execution_mode == ExecutionMode::Paper) {
            return transition_paper(desired_sign, desired_quantity, state, origin_seq, strategy, ticker,
                                    thesis);
        }
        return transition_reconciled(desired_sign, desired_quantity, state, origin_seq, strategy,
                                     ticker, thesis);
    }

    void apply_paper_intents(const std::vector<OrderIntent>& intents, const QuoteBook& book) {
        for (const auto& intent : intents) {
            inventory_.apply_paper(intent, book, config_.fee_rate, config_.paper_slippage);
        }
        sync_projection_to_inventory();
    }

    Inventory& inventory() { return inventory_; }
    const Inventory& inventory() const { return inventory_; }
    const ControllerConfig& config() const { return config_; }
    double projected_yes_qty() const { return projected_yes_qty_; }
    double projected_no_qty() const { return projected_no_qty_; }
    std::uint64_t reconciliation_epoch() const { return reconciliation_epoch_; }
    bool close_pending() const { return pending_close_.active; }
    const std::string& pending_transition_group() const { return pending_close_.group; }

private:
    static constexpr double kQuantityEpsilon = 1e-8;

    struct PendingClose {
        bool active{false};
        Side side{Side::Yes};
        int desired_sign{0};
        double desired_quantity{0.0};
        std::string group;
        std::string thesis;
        bool close_inflight{false};
    };

    static double side_quantity(const Inventory& inventory, Side side) {
        return side == Side::Yes ? inventory.yes_qty : inventory.no_qty;
    }

    double projected_quantity(Side side) const {
        return side == Side::Yes ? projected_yes_qty_ : projected_no_qty_;
    }

    double bid_for(Side side, const SharedState& state) const {
        return side == Side::Yes ? state.book.yes_bid : state.book.no_bid;
    }

    double ask_for(Side side, const SharedState& state) const {
        return side == Side::Yes ? state.book.yes_ask : state.book.no_ask;
    }

    std::string next_group() { return "transition-" + std::to_string(++transition_counter_); }

    void add_intent(std::vector<OrderIntent>& intents, std::string& group, Side side, Action action,
                    double quantity, double reference_price, std::string reason,
                    const SharedState& state, std::uint64_t origin_seq, std::string_view strategy,
                    std::string_view ticker, const std::string& thesis) {
        if (!(quantity > kQuantityEpsilon) || !std::isfinite(quantity)) return;
        if (group.empty()) group = next_group();
        intents.push_back({++intent_counter_, state.recv_ns, origin_seq, std::string(strategy),
                           std::string(ticker), group, thesis, side, action, quantity,
                           reference_price, std::move(reason)});
        project(intents.back());
    }

    std::vector<OrderIntent> transition_paper(int desired_sign, double desired_quantity,
                                              const SharedState& state, std::uint64_t origin_seq,
                                              std::string_view strategy, std::string_view ticker,
                                              const std::string& thesis) {
        std::vector<OrderIntent> intents;
        std::string group;
        if (desired_sign == 0) {
            add_intent(intents, group, Side::Yes, Action::Sell, projected_yes_qty_, state.book.yes_bid,
                       "economic_flat_close_YES", state, origin_seq, strategy, ticker, thesis);
            add_intent(intents, group, Side::No, Action::Sell, projected_no_qty_, state.book.no_bid,
                       "economic_flat_close_NO", state, origin_seq, strategy, ticker, thesis);
            return intents;
        }
        if (desired_sign > 0) {
            add_intent(intents, group, Side::No, Action::Sell, projected_no_qty_, state.book.no_bid,
                       "paired_flip_close_NO", state, origin_seq, strategy, ticker, thesis);
            if (projected_yes_qty_ + kQuantityEpsilon < desired_quantity) {
                add_intent(intents, group, Side::Yes, Action::Buy,
                           desired_quantity - projected_yes_qty_, state.book.yes_ask,
                           "express_or_resize_YES", state, origin_seq, strategy, ticker, thesis);
            } else if (projected_yes_qty_ > desired_quantity + kQuantityEpsilon) {
                add_intent(intents, group, Side::Yes, Action::Sell,
                           projected_yes_qty_ - desired_quantity, state.book.yes_bid, "resize_YES",
                           state, origin_seq, strategy, ticker, thesis);
            }
        } else {
            add_intent(intents, group, Side::Yes, Action::Sell, projected_yes_qty_, state.book.yes_bid,
                       "paired_flip_close_YES", state, origin_seq, strategy, ticker, thesis);
            if (projected_no_qty_ + kQuantityEpsilon < desired_quantity) {
                add_intent(intents, group, Side::No, Action::Buy,
                           desired_quantity - projected_no_qty_, state.book.no_ask,
                           "express_or_resize_NO", state, origin_seq, strategy, ticker, thesis);
            } else if (projected_no_qty_ > desired_quantity + kQuantityEpsilon) {
                add_intent(intents, group, Side::No, Action::Sell,
                           projected_no_qty_ - desired_quantity, state.book.no_bid, "resize_NO", state,
                           origin_seq, strategy, ticker, thesis);
            }
        }
        return intents;
    }

    void begin_pending_close(Side side, int desired_sign, double desired_quantity,
                             const std::string& thesis) {
        pending_close_.active = true;
        pending_close_.side = side;
        pending_close_.desired_sign = desired_sign;
        pending_close_.desired_quantity = desired_quantity;
        pending_close_.group = next_group();
        pending_close_.thesis = thesis;
        pending_close_.close_inflight = false;
    }

    std::vector<OrderIntent> service_pending_close(int desired_sign, double desired_quantity,
                                                   const SharedState& state,
                                                   std::uint64_t origin_seq,
                                                   std::string_view strategy,
                                                   std::string_view ticker,
                                                   const std::string& thesis) {
        std::vector<OrderIntent> intents;
        pending_close_.desired_sign = desired_sign;
        pending_close_.desired_quantity = desired_quantity;
        pending_close_.thesis = thesis;
        const Side old_side = pending_close_.side;
        const double authoritative = side_quantity(inventory_, old_side);
        const double projected = projected_quantity(old_side);

        if (authoritative > kQuantityEpsilon) {
            // A periodic position snapshot may still show the old position while
            // the close order is working. Keep one close in flight and reissue it
            // only after a terminal failure or terminal partial fill.
            if (!pending_close_.close_inflight) {
                std::string group = pending_close_.group;
                add_intent(intents, group, old_side, Action::Sell, authoritative,
                           bid_for(old_side, state), "confirmed_flip_close_" +
                               std::string(side_name(old_side)),
                           state, origin_seq, strategy, ticker, thesis);
                pending_close_.group = group;
                pending_close_.close_inflight = !intents.empty();
            }
            return intents;
        }
        if (projected > kQuantityEpsilon) {
            // An opposite-side buy may still be in flight even though the last
            // authoritative snapshot is zero. Do not open the new side yet.
            return intents;
        }

        const std::string preserved_group = pending_close_.group;
        pending_close_.active = false;
        pending_close_.close_inflight = false;
        if (desired_sign == 0) return intents;

        const Side desired_side = desired_sign > 0 ? Side::Yes : Side::No;
        const Side opposite_side = desired_sign > 0 ? Side::No : Side::Yes;
        if (side_quantity(inventory_, opposite_side) > kQuantityEpsilon ||
            projected_quantity(opposite_side) > kQuantityEpsilon) {
            begin_pending_close(opposite_side, desired_sign, desired_quantity, thesis);
            pending_close_.group = preserved_group;
            return service_pending_close(desired_sign, desired_quantity, state, origin_seq, strategy,
                                         ticker, thesis);
        }

        std::string group = preserved_group;
        const double projected_desired = projected_quantity(desired_side);
        if (projected_desired + kQuantityEpsilon < desired_quantity) {
            add_intent(intents, group, desired_side, Action::Buy,
                       desired_quantity - projected_desired, ask_for(desired_side, state),
                       "confirmed_flip_open_" + std::string(side_name(desired_side)), state,
                       origin_seq, strategy, ticker, thesis);
        } else if (projected_desired > desired_quantity + kQuantityEpsilon) {
            add_intent(intents, group, desired_side, Action::Sell,
                       projected_desired - desired_quantity, bid_for(desired_side, state),
                       "resize_" + std::string(side_name(desired_side)), state, origin_seq, strategy,
                       ticker, thesis);
        }
        return intents;
    }

    std::vector<OrderIntent> transition_reconciled(int desired_sign, double desired_quantity,
                                                   const SharedState& state,
                                                   std::uint64_t origin_seq,
                                                   std::string_view strategy,
                                                   std::string_view ticker,
                                                   const std::string& thesis) {
        if (pending_close_.active) {
            return service_pending_close(desired_sign, desired_quantity, state, origin_seq, strategy,
                                         ticker, thesis);
        }

        std::vector<OrderIntent> intents;
        std::string group;
        if (desired_sign == 0) {
            add_intent(intents, group, Side::Yes, Action::Sell,
                       std::min(projected_yes_qty_, inventory_.yes_qty), state.book.yes_bid,
                       "economic_flat_close_YES", state, origin_seq, strategy, ticker, thesis);
            add_intent(intents, group, Side::No, Action::Sell,
                       std::min(projected_no_qty_, inventory_.no_qty), state.book.no_bid,
                       "economic_flat_close_NO", state, origin_seq, strategy, ticker, thesis);
            return intents;
        }

        const Side desired_side = desired_sign > 0 ? Side::Yes : Side::No;
        const Side opposite_side = desired_sign > 0 ? Side::No : Side::Yes;
        if (side_quantity(inventory_, opposite_side) > kQuantityEpsilon ||
            projected_quantity(opposite_side) > kQuantityEpsilon) {
            begin_pending_close(opposite_side, desired_sign, desired_quantity, thesis);
            return service_pending_close(desired_sign, desired_quantity, state, origin_seq, strategy,
                                         ticker, thesis);
        }

        const double projected_desired = projected_quantity(desired_side);
        if (projected_desired + kQuantityEpsilon < desired_quantity) {
            add_intent(intents, group, desired_side, Action::Buy,
                       desired_quantity - projected_desired, ask_for(desired_side, state),
                       "express_or_resize_" + std::string(side_name(desired_side)), state,
                       origin_seq, strategy, ticker, thesis);
        } else if (projected_desired > desired_quantity + kQuantityEpsilon) {
            add_intent(intents, group, desired_side, Action::Sell,
                       projected_desired - desired_quantity, bid_for(desired_side, state),
                       "resize_" + std::string(side_name(desired_side)), state, origin_seq, strategy,
                       ticker, thesis);
        }
        return intents;
    }

    void project(const OrderIntent& intent) {
        double& quantity = intent.side == Side::Yes ? projected_yes_qty_ : projected_no_qty_;
        if (intent.action == Action::Buy) quantity += intent.quantity;
        else quantity = std::max(0.0, quantity - intent.quantity);
    }

    void sync_projection_to_inventory() {
        projected_yes_qty_ = inventory_.yes_qty;
        projected_no_qty_ = inventory_.no_qty;
    }

    ControllerConfig config_;
    Inventory inventory_;
    double projected_yes_qty_{0.0};
    double projected_no_qty_{0.0};
    std::uint64_t transition_counter_{0};
    std::uint64_t intent_counter_{0};
    std::uint64_t thesis_counter_{0};
    std::uint64_t reconciliation_epoch_{0};
    int thesis_sign_{0};
    int latest_desired_sign_{0};
    double latest_desired_quantity_{0.0};
    std::string latest_thesis_;
    PendingClose pending_close_;
};

struct EngineConfig {
    ControllerConfig controller;
    OddsControllerConfig odds;
    std::string ticker{"KXSOL"};
    bool allow_noncausal_teacher_events{false};
};

struct DecisionRecord {
    std::uint64_t seq{0};
    std::uint64_t recv_ns{0};
    std::string event_kind;
    bool execution_control{false};
    bool teacher_blocked{false};
    double target{0.0};
    double raw_strategy_target{0.0};
    double confidence{0.0};
    double score{0.0};
    double exhaustion{0.0};
    double reversal{0.0};
    double resumed_leg{0.0};
    double predicted_yes_bid{0.0};
    double predicted_no_bid{0.0};
    double yes_edge{0.0};
    double no_edge{0.0};
    double leader_residual{0.0};
    double boundary_sensitivity{1.0};
    double yes_qty{0.0};
    double no_qty{0.0};
    double projected_yes_qty{0.0};
    double projected_no_qty{0.0};
    double realized_pnl{0.0};
    std::uint64_t reconciliation_epoch{0};
    std::size_t intents{0};
};

class Engine {
public:
    Engine(Strategy& strategy, EngineConfig config)
        : strategy_(strategy), config_(std::move(config)), controller_(config_.controller),
          odds_controller_(config_.odds) {}

    std::pair<DecisionRecord, std::vector<OrderIntent>> on_event(const Event& event) {
        state_.update(event);
        const bool execution_control = is_execution_control_event(event);
        const bool teacher_blocked =
            is_noncausal_teacher_event(event) && !config_.allow_noncausal_teacher_events;
        double raw_strategy_target = have_evidence_ ? last_evidence_.signed_target : 0.0;
        if (execution_control) {
            controller_.apply_execution_event(event);
        } else if (!teacher_blocked) {
            last_evidence_ = strategy_.update(event, state_);
            raw_strategy_target = last_evidence_.signed_target;
            last_signal_ = odds_controller_.update(last_evidence_, state_);
            have_evidence_ = true;
            have_signal_ = true;
        }
        const StrategySignal signal = have_signal_ ? last_signal_ : StrategySignal{};
        const std::uint64_t sequence = event.uinteger("seq", state_.event_count);
        auto intents = controller_.transition(signal.signed_target, signal, state_, sequence,
                                              strategy_.name(), config_.ticker);
        if (config_.controller.execution_mode == ExecutionMode::Paper) {
            controller_.apply_paper_intents(intents, state_.book);
        }
        const auto& inventory = controller_.inventory();
        DecisionRecord record{
            sequence,
            state_.recv_ns,
            event.get("kind", "unknown"),
            execution_control,
            teacher_blocked,
            signal.signed_target,
            raw_strategy_target,
            signal.confidence,
            signal.directional_score,
            signal.exhaustion,
            signal.reversal,
            signal.resumed_leg,
            signal.predicted_yes_bid,
            signal.predicted_no_bid,
            signal.yes_edge,
            signal.no_edge,
            signal.leader_residual,
            signal.boundary_sensitivity,
            inventory.yes_qty,
            inventory.no_qty,
            controller_.projected_yes_qty(),
            controller_.projected_no_qty(),
            inventory.realized_pnl,
            controller_.reconciliation_epoch(),
            intents.size(),
        };
        return {record, std::move(intents)};
    }

    const SharedState& state() const { return state_; }
    const Inventory& inventory() const { return controller_.inventory(); }
    const TargetController& controller() const { return controller_; }

private:
    Strategy& strategy_;
    EngineConfig config_;
    TargetController controller_;
    OddsFirstController odds_controller_;
    SharedState state_;
    StrategySignal last_evidence_{};
    StrategySignal last_signal_{};
    bool have_evidence_{false};
    bool have_signal_{false};
};

inline void write_decision_header(std::ostream& output) {
    output << "seq\trecv_ns\tevent_kind\texecution_control\tteacher_blocked\ttarget\t"
              "raw_strategy_target\tconfidence\tscore\texhaustion\treversal\tresumed_leg\t"
              "predicted_yes_bid\tpredicted_no_bid\tyes_edge\tno_edge\tleader_residual\t"
              "boundary_sensitivity\tyes_qty\tno_qty\tprojected_yes_qty\tprojected_no_qty\t"
              "realized_pnl\treconciliation_epoch\tintent_count\n";
}

inline void write_decision(std::ostream& output, const DecisionRecord& record) {
    output << record.seq << '\t' << record.recv_ns << '\t' << record.event_kind << '\t'
           << (record.execution_control ? 1 : 0) << '\t' << (record.teacher_blocked ? 1 : 0)
           << '\t' << std::setprecision(12) << record.target << '\t'
           << record.raw_strategy_target << '\t' << record.confidence << '\t' << record.score
           << '\t' << record.exhaustion << '\t' << record.reversal << '\t'
           << record.resumed_leg << '\t' << record.predicted_yes_bid << '\t'
           << record.predicted_no_bid << '\t' << record.yes_edge << '\t' << record.no_edge
           << '\t' << record.leader_residual << '\t' << record.boundary_sensitivity << '\t'
           << record.yes_qty << '\t' << record.no_qty << '\t' << record.projected_yes_qty
           << '\t' << record.projected_no_qty << '\t' << record.realized_pnl << '\t'
           << record.reconciliation_epoch << '\t' << record.intents << '\n';
}

}  // namespace oracle
