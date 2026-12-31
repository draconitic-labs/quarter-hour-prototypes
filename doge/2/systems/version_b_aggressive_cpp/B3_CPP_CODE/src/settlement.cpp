#include "doge/settlement.hpp"
#include <algorithm>
#include <cmath>
#include <numeric>
namespace doge {
SettlementGeometry::SettlementGeometry(unsigned decimals, bool equality_resolves_yes)
    : decimals_(decimals), equality_resolves_yes_(equality_resolves_yes) {}
void SettlementGeometry::set_opening_samples(const std::array<double, sample_count> &samples) {
    opening_samples_ = samples; opening_samples_present_ = true; opening_target_override_.reset();
}
void SettlementGeometry::set_opening_target(double target) { opening_target_override_ = target; }
void SettlementGeometry::clear_closing_window() { closing_ = {}; }
bool SettlementGeometry::put_closing_sample(std::size_t index, double value, bool official,
                                            std::int64_t timestamp) {
    if (index >= sample_count || !std::isfinite(value) || value <= 0.0) return false;
    auto &slot = closing_[index];
    if (slot.present && slot.official && !official) return false;
    slot = SampleSlot{value, true, official, timestamp};
    return true;
}
double SettlementGeometry::opening_raw() const {
    if (!opening_samples_present_) return opening_target_override_.value_or(0.0);
    return std::accumulate(opening_samples_.begin(), opening_samples_.end(), 0.0) /
           static_cast<double>(sample_count);
}
double SettlementGeometry::rounded(double value) const {
    const double scale = std::pow(10.0, static_cast<int>(decimals_));
    return std::round(value * scale) / scale;
}
double SettlementGeometry::opening_rounded() const { return opening_target_override_.value_or(rounded(opening_raw())); }
double SettlementGeometry::closing_raw() const {
    double sum = 0.0; std::size_t count = 0;
    for (const auto &s : closing_) if (s.present) { sum += s.value; ++count; }
    return count == sample_count ? sum / static_cast<double>(sample_count) : 0.0;
}
double SettlementGeometry::closing_rounded() const { return rounded(closing_raw()); }
std::size_t SettlementGeometry::locked_official_count() const {
    return static_cast<std::size_t>(std::count_if(closing_.begin(), closing_.end(),
        [](const SampleSlot &s) { return s.present && s.official; }));
}
std::size_t SettlementGeometry::present_count() const {
    return static_cast<std::size_t>(std::count_if(closing_.begin(), closing_.end(),
        [](const SampleSlot &s) { return s.present; }));
}
double SettlementGeometry::locked_official_sum() const {
    double sum = 0.0; for (const auto &s : closing_) if (s.present && s.official) sum += s.value; return sum;
}
double SettlementGeometry::decision_boundary_raw() const {
    const double unit = std::pow(10.0, -static_cast<int>(decimals_));
    return equality_resolves_yes_ ? opening_rounded() - 0.5 * unit
                                  : opening_rounded() + 0.5 * unit;
}
std::optional<double> SettlementGeometry::required_remaining_average() const {
    const std::size_t locked = locked_official_count();
    if (locked >= sample_count) return std::nullopt;
    return (static_cast<double>(sample_count) * decision_boundary_raw() - locked_official_sum()) /
           static_cast<double>(sample_count - locked);
}
bool SettlementGeometry::resolves_yes_if_complete() const {
    if (present_count() != sample_count) return false;
    return equality_resolves_yes_ ? closing_rounded() >= opening_rounded()
                                  : closing_rounded() > opening_rounded();
}
const std::array<SampleSlot, SettlementGeometry::sample_count> &SettlementGeometry::closing_slots() const { return closing_; }
double normal_cdf(double x) { return 0.5 * std::erfc(-x / std::sqrt(2.0)); }
double final_window_yes_probability(const SettlementGeometry &g, double mean, double variance) {
    const auto locked = g.locked_official_count();
    if (locked >= SettlementGeometry::sample_count) return g.resolves_yes_if_complete() ? 1.0 : 0.0;
    const double remaining = static_cast<double>(SettlementGeometry::sample_count - locked);
    const double threshold_sum = static_cast<double>(SettlementGeometry::sample_count) * g.decision_boundary_raw() -
                                 g.locked_official_sum();
    const double z = (remaining * mean - threshold_sum) /
                     std::sqrt(std::max(variance * remaining, 1e-18));
    return std::clamp(normal_cdf(z), 0.0, 1.0);
}
}
