#include "oracle/engine.hpp"

#include <cassert>
#include <cmath>
#include <iostream>

namespace {

class FieldTargetStrategy final : public oracle::Strategy {
public:
    oracle::StrategySignal update(const oracle::Event& event,
                                  const oracle::SharedState&) override {
        ++updates;
        oracle::StrategySignal signal;
        signal.signed_target = event.number("strategy_target", last_target);
        signal.directional_score = 3.0 * signal.signed_target;
        signal.reversal = signal.signed_target;
        signal.confidence = 1.0;
        last_target = signal.signed_target;
        return signal;
    }

    const char* name() const override { return "field-target-test"; }

    int updates{0};
    double last_target{0.0};
};

oracle::Event market_event(std::uint64_t seq, double target) {
    oracle::Event event;
    const bool yes = target > 0.0;
    event.fields = {
        {"kind", "book"},
        {"lane", "kalshi"},
        {"seq", std::to_string(seq)},
        {"recv_ns", std::to_string(seq)},
        {"yes_bid", "0.49"},
        {"yes_ask", "0.51"},
        {"no_bid", "0.49"},
        {"no_ask", "0.51"},
        {"future_yes_bid", yes ? "0.86" : "0.14"},
        {"future_no_bid", yes ? "0.14" : "0.86"},
        {"strategy_target", oracle::format_double(target)},
    };
    return event;
}

oracle::Event position(std::uint64_t seq, double yes, double no) {
    oracle::Event event;
    event.fields = {
        {"kind", "position_snapshot"},
        {"seq", std::to_string(seq)},
        {"recv_ns", std::to_string(seq)},
        {"yes_qty", oracle::format_double(yes)},
        {"no_qty", oracle::format_double(no)},
        {"yes_avg", yes > 0.0 ? "0.51" : "0"},
        {"no_avg", no > 0.0 ? "0.51" : "0"},
    };
    return event;
}

}  // namespace

int main() {
    FieldTargetStrategy strategy;
    oracle::EngineConfig config;
    config.controller.execution_mode = oracle::ExecutionMode::Reconciled;
    config.controller.max_position = 10.0;
    config.controller.minimum_expression = 0.0;
    oracle::Engine engine(strategy, config);

    auto [first_decision, first_intents] = engine.on_event(market_event(1, 0.8));
    assert(strategy.updates == 1);
    assert(first_decision.target > 0.0);
    assert(first_intents.size() == 1);
    assert(first_intents.front().side == oracle::Side::Yes);
    assert(first_intents.front().action == oracle::Action::Buy);
    const double quantity = first_intents.front().quantity;
    assert(quantity > 9.0);
    assert(engine.inventory().yes_qty == 0.0);
    assert(std::abs(engine.controller().projected_yes_qty() - quantity) < 1e-12);

    auto [second_decision, second_intents] = engine.on_event(market_event(2, 0.8));
    assert(strategy.updates == 2);
    assert(second_intents.empty());
    assert(second_decision.projected_yes_qty == quantity);

    auto [snapshot_decision, snapshot_intents] = engine.on_event(position(3, quantity, 0.0));
    assert(strategy.updates == 2);
    assert(snapshot_decision.execution_control);
    assert(snapshot_intents.empty());
    assert(std::abs(engine.inventory().yes_qty - quantity) < 1e-8);

    auto [flip_decision, flip_intents] = engine.on_event(market_event(4, -0.8));
    assert(strategy.updates == 3);
    assert(flip_decision.target < 0.0);
    assert(flip_intents.size() == 1);
    assert(flip_intents[0].side == oracle::Side::Yes);
    assert(flip_intents[0].action == oracle::Action::Sell);
    const std::string flip_group = flip_intents[0].transition_group;
    assert(engine.controller().close_pending());
    assert(engine.controller().projected_no_qty() == 0.0);

    auto [waiting_decision, waiting_intents] = engine.on_event(market_event(5, -0.8));
    (void)waiting_decision;
    assert(waiting_intents.empty());

    // A periodic snapshot that still shows the old position must not duplicate
    // the close while the first close is working.
    auto [still_open_decision, still_open_intents] = engine.on_event(position(6, quantity, 0.0));
    (void)still_open_decision;
    assert(still_open_intents.empty());

    oracle::Event rejected;
    rejected.fields = {
        {"kind", "order_rejected"},
        {"seq", "7"},
        {"recv_ns", "7"},
        {"status", "rejected"},
        {"client_order_id", "close-order"},
    };
    auto [rejected_decision, replacement_intents] = engine.on_event(rejected);
    assert(strategy.updates == 4);  // execution state cannot perturb alpha state
    assert(rejected_decision.execution_control);
    assert(replacement_intents.size() == 1);
    assert(replacement_intents[0].side == oracle::Side::Yes);
    assert(replacement_intents[0].action == oracle::Action::Sell);
    assert(replacement_intents[0].transition_group == flip_group);

    // Only the authoritative zero-position witness unlocks the opposite buy.
    auto [closed_decision, open_intents] = engine.on_event(position(8, 0.0, 0.0));
    (void)closed_decision;
    assert(open_intents.size() == 1);
    assert(open_intents[0].side == oracle::Side::No);
    assert(open_intents[0].action == oracle::Action::Buy);
    assert(open_intents[0].transition_group == flip_group);
    assert(engine.controller().projected_yes_qty() == 0.0);
    assert(engine.controller().projected_no_qty() > 9.0);

    // The noncausal teacher is blocked from the live authority by default.
    oracle::Event teacher;
    teacher.fields = {{"kind", "teacher_target"}, {"seq", "9"}, {"recv_ns", "9"},
                      {"target", "1"}};
    auto [teacher_decision, teacher_intents] = engine.on_event(teacher);
    assert(teacher_decision.teacher_blocked);
    assert(strategy.updates == 4);
    assert(teacher_intents.empty());

    // Paper mode can perform the paired close/open in one synchronous call
    // because the close is filled immediately by the paper execution model.
    FieldTargetStrategy paper_strategy;
    oracle::EngineConfig paper_config;
    paper_config.controller.execution_mode = oracle::ExecutionMode::Paper;
    paper_config.controller.max_position = 10.0;
    oracle::Engine paper_engine(paper_strategy, paper_config);
    auto [paper_yes_decision, paper_yes_intents] = paper_engine.on_event(market_event(10, 0.8));
    (void)paper_yes_decision;
    assert(paper_yes_intents.size() == 1);
    auto [paper_flip_decision, paper_flip_intents] = paper_engine.on_event(market_event(11, -0.8));
    (void)paper_flip_decision;
    assert(paper_flip_intents.size() == 2);
    assert(paper_flip_intents[0].side == oracle::Side::Yes);
    assert(paper_flip_intents[0].action == oracle::Action::Sell);
    assert(paper_flip_intents[1].side == oracle::Side::No);
    assert(paper_flip_intents[1].action == oracle::Action::Buy);
    assert(paper_flip_intents[0].transition_group == paper_flip_intents[1].transition_group);

    std::cout << "confirmed close-before-open execution tests passed\n";
}
