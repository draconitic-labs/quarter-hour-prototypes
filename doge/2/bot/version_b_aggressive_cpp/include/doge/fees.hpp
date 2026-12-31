#pragma once
namespace doge {
[[nodiscard]] double kalshi_fee(double contracts, double price,
                                double multiplier = 0.07,
                                double rounding_unit = 0.0001);
}
