#pragma once
#include "doge/benchmark.hpp"
#include "doge/config.hpp"
#include "doge/decision.hpp"
#include "doge/execution.hpp"
#include "doge/kalshi_client.hpp"
#include "doge/network.hpp"
#include "doge/probability.hpp"
#include "doge/recorder.hpp"
#include "doge/response.hpp"
#include "doge/settlement.hpp"
#include "doge/source_adapters.hpp"
#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>
namespace doge {
class Engine {
public:
    explicit Engine(EngineConfig config);~Engine();int run(std::chrono::seconds duration);
private:
    struct SourceLane {
        SourceId source{};std::vector<doge_event>storage;doge_spsc_ring ring{};std::atomic<bool>overflow{false};
        SourceLane(SourceId source_id,std::size_t capacity);SourceLane(const SourceLane&)=delete;SourceLane&operator=(const SourceLane&)=delete;
    };
    SourceLane*lane(SourceId source);void push_batch(SourceId source,const ParsedBatch&batch);void start_sources();void stop_sources();void seed_demo();void generate_demo_tick(std::uint64_t tick,std::uint64_t now_ns);bool drain();void apply(const doge_event&event);void evaluate(std::uint64_t now_ns);void update_settlement_sample(double value,bool official,std::uint64_t source_ns);void maybe_rollover();void print_status(std::uint64_t now_ns);
    EngineConfig config_;KalshiClient kalshi_;std::unique_ptr<OrderTransport>transport_;std::unique_ptr<SellFirstExecutionOwner>execution_;ProspectiveRecorder recorder_;std::vector<std::unique_ptr<SourceLane>>lanes_;std::vector<std::unique_ptr<WebSocketFeed>>websockets_;std::vector<std::unique_ptr<SseFeed>>sse_;std::atomic<bool>stopping_{false};
    ContractMetadata metadata_;SettlementGeometry settlement_;ConstituentMesh mesh_;KalshiBook kalshi_book_;ReferenceState reference_;FairState fair_;std::vector<ResponseForecast>forecasts_;AggressiveProbabilityModel probability_;AggressiveResponseModel response_;AggressiveDecisionEngine decision_;Target latest_target_;std::uint64_t last_evaluation_ns_{};std::uint64_t last_print_ns_{};std::uint64_t last_provisional_second_{UINT64_MAX};
};
}
