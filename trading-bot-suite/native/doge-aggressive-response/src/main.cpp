#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <limits>
#include <string>

namespace {
constexpr const char *protocol = "DOGE_RESPONSE_V1";
constexpr const char *source_sha256 =
    "b9b4d11a8b0ad91e18ddfe7aa0f65a9967449bb4f93fee989b60a07484b623a8";
constexpr std::array<double, 3> horizons{0.10, 0.40, 1.50};
constexpr std::array<double, 3> speeds{0.22, 0.48, 0.74};

[[nodiscard]] bool finite(const std::array<double, 9> &features,
                          const std::array<double, 3> &predictions) {
    for (const double value : features) {
        if (!std::isfinite(value)) {
            return false;
        }
    }
    for (const double value : predictions) {
        if (!std::isfinite(value)) {
            return false;
        }
    }
    return true;
}

[[nodiscard]] double response(const std::size_t model,
                              const std::array<double, 9> &features,
                              const std::array<double, 3> &predictions) {
    if (std::abs(predictions[model]) >= 1e-9) {
        return std::clamp(predictions[model], -4.0, 4.0);
    }
    const double horizon = horizons[model];
    const double fallback = speeds[model] * features[1]
        + 0.35 * horizon * features[2]
        + 0.04 * horizon * horizon * features[3]
        + 0.004 * features[4]
        + 0.003 * features[5];
    return std::clamp(fallback, -4.0, 4.0);
}
} // namespace

int main() {
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    std::cout << std::setprecision(std::numeric_limits<double>::max_digits10);

    std::string tag;
    while (std::cin >> tag) {
        std::uint64_t generation{};
        std::uint64_t cut_ns{};
        std::string supplied_hash;
        std::array<double, 9> features{};
        std::array<double, 3> predictions{};
        if (tag != protocol || !(std::cin >> generation >> cut_ns >> supplied_hash)) {
            return 2;
        }
        for (double &value : features) {
            if (!(std::cin >> value)) {
                return 2;
            }
        }
        for (double &value : predictions) {
            if (!(std::cin >> value)) {
                return 2;
            }
        }
        if (generation == 0 || supplied_hash != source_sha256 || !finite(features, predictions)) {
            return 3;
        }
        std::cout << protocol << ' ' << generation << ' ' << cut_ns << ' '
                  << source_sha256;
        for (std::size_t model = 0; model < horizons.size(); ++model) {
            std::cout << ' ' << response(model, features, predictions);
        }
        std::cout << '\n' << std::flush;
        if (!std::cout) {
            return 4;
        }
    }
    return std::cin.eof() ? 0 : 2;
}
