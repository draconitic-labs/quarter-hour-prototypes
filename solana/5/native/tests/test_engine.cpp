#include "oracle/engine.hpp"

#include <cassert>
#include <iostream>

class FlipStrategy final : public oracle::Strategy {
public:
    oracle::StrategySignal update(const oracle::Event&, const oracle::SharedState&) override {
        oracle::StrategySignal signal;
        signal.signed_target = (++count < 3) ? 0.8 : -0.8;
        signal.directional_score = 3.0 * signal.signed_target;
        return signal;
    }
    const char* name() const override { return "flip-test"; }
    int count{0};
};

int main() {
    FlipStrategy strategy;
    oracle::EngineConfig config;
    config.controller.max_position = 2.0;
    config.controller.minimum_expression = 0.0;
    config.controller.paper_slippage = 0.0;
    oracle::Engine engine(strategy, config);

    oracle::Event event;
    event.fields = {{"kind", "book"}, {"lane", "kalshi"}, {"recv_ns", "1"},
                    {"yes_bid", ".49"}, {"yes_ask", ".51"}, {"no_bid", ".49"},
                    {"no_ask", ".51"}, {"future_yes_bid", ".86"},
                    {"future_no_bid", ".14"}};
    auto first = engine.on_event(event);
    event.fields["recv_ns"] = "2";
    auto second = engine.on_event(event);
    event.fields["recv_ns"] = "3";
    event.fields["future_yes_bid"] = ".14";
    event.fields["future_no_bid"] = ".86";
    auto flip = engine.on_event(event);

    assert(first.second.size() == 1);
    assert(second.second.empty());
    assert(flip.second.size() == 2);
    assert(flip.second[0].action == oracle::Action::Sell &&
           flip.second[0].side == oracle::Side::Yes);
    assert(flip.second[1].action == oracle::Action::Buy &&
           flip.second[1].side == oracle::Side::No);
    assert(flip.second[0].transition_group == flip.second[1].transition_group);
    std::cout << "engine tests passed\n";
}
