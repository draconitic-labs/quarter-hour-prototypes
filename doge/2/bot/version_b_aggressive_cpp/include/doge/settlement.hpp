#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
namespace doge {
struct SampleSlot {
    double value{};
    bool present{};
    bool official{};
    std::int64_t source_unix_ms{};
};
class SettlementGeometry {
public:
    static constexpr std::size_t sample_count = 60;
    explicit SettlementGeometry(unsigned decimals = 7, bool equality_resolves_yes = true);
    void set_opening_samples(const std::array<double, sample_count> &samples);
    void set_opening_target(double rounded_target);
    void clear_closing_window();
    bool put_closing_sample(std::size_t index, double value, bool official,
                            std::int64_t source_unix_ms);
    [[nodiscard]] double opening_raw() const;
    [[nodiscard]] double opening_rounded() const;
    [[nodiscard]] double closing_raw() const;
    [[nodiscard]] double closing_rounded() const;
    [[nodiscard]] std::size_t locked_official_count() const;
    [[nodiscard]] std::size_t present_count() const;
    [[nodiscard]] double locked_official_sum() const;
    [[nodiscard]] double decision_boundary_raw() const;
    [[nodiscard]] std::optional<double> required_remaining_average() const;
    [[nodiscard]] bool resolves_yes_if_complete() const;
    [[nodiscard]] const std::array<SampleSlot, sample_count> &closing_slots() const;
private:
    [[nodiscard]] double rounded(double value) const;
    unsigned decimals_;
    bool equality_resolves_yes_;
    std::array<double, sample_count> opening_samples_{};
    bool opening_samples_present_{};
    std::optional<double> opening_target_override_;
    std::array<SampleSlot, sample_count> closing_{};
};
[[nodiscard]] double normal_cdf(double x);
[[nodiscard]] double final_window_yes_probability(const SettlementGeometry &geometry,
                                                  double remaining_mean,
                                                  double per_sample_variance);
}
