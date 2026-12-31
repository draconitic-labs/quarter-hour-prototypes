#pragma once
#include "doge/types.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
namespace doge {
class ConstituentMesh {
public:
    ConstituentMesh();
    void apply(const doge_event &event);
    void reset(SourceId source);
    void set_connected(SourceId source, bool connected);
    [[nodiscard]] VenueState *venue(SourceId source);
    [[nodiscard]] const VenueState *venue(SourceId source) const;
    [[nodiscard]] ReferenceState reconstruct(std::uint64_t now_ns);
private:
    struct HistoryPoint { std::uint64_t ns{}; double level{}; };
    [[nodiscard]] double venue_level(const VenueState &venue) const;
    [[nodiscard]] double venue_depth(const VenueState &venue) const;
    [[nodiscard]] double freshness(const VenueState &venue, std::uint64_t now_ns) const;
    void push_history(std::uint64_t now_ns, double level);
    std::unordered_map<std::uint32_t, VenueState> venues_;
    std::array<HistoryPoint, 512> history_{};
    std::size_t history_head_{};
    std::size_t history_size_{};
    double previous_level_{};
    double ewma_variance_{1e-8};
    double derivative_basis_{};
};
}
