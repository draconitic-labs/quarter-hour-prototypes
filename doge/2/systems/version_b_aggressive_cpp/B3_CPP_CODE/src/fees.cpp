#include "doge/fees.hpp"
#include <algorithm>
#include <cmath>
namespace doge {
double kalshi_fee(double contracts, double price, double multiplier, double rounding_unit) {
    if (contracts <= 0.0 || multiplier <= 0.0) return 0.0;
    const double p = std::clamp(price, 0.0, 1.0);
    const double raw = multiplier * contracts * p * (1.0 - p);
    return rounding_unit > 0.0 ? std::ceil((raw - 1e-14) / rounding_unit) * rounding_unit : raw;
}
}
