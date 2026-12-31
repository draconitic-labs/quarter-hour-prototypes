#pragma once

#include <algorithm>
#include <cstdint>
#include <cmath>
#include <complex>
#include <deque>
#include <limits>
#include <numeric>
#include <vector>

namespace oracle {

inline double clamp(double x, double lo, double hi) { return std::max(lo, std::min(hi, x)); }
inline double logistic(double x) {
    if (x >= 0.0) { const auto e = std::exp(-x); return 1.0 / (1.0 + e); }
    const auto e = std::exp(x); return e / (1.0 + e);
}
inline double safe_logit(double p) { p = clamp(p, 1e-9, 1.0 - 1e-9); return std::log(p / (1.0 - p)); }
inline double signum(double x) { return (x > 0.0) - (x < 0.0); }

class Ema {
public:
    explicit Ema(double alpha = 0.2) : alpha_(clamp(alpha, 1e-9, 1.0)) {}
    double update(double x) {
        if (!ready_) { value_ = x; ready_ = true; }
        else value_ += alpha_ * (x - value_);
        return value_;
    }
    double value() const { return value_; }
    bool ready() const { return ready_; }
private:
    double alpha_;
    double value_{0.0};
    bool ready_{false};
};

class Derivative {
public:
    double update(double x, std::uint64_t t_ns) {
        if (!ready_ || t_ns <= last_t_) { last_x_ = x; last_t_ = t_ns; ready_ = true; return value_; }
        const double dt = static_cast<double>(t_ns - last_t_) / 1e9;
        value_ = dt > 0.0 ? (x - last_x_) / dt : value_;
        last_x_ = x; last_t_ = t_ns;
        return value_;
    }
    double value() const { return value_; }
private:
    double last_x_{0.0};
    double value_{0.0};
    std::uint64_t last_t_{0};
    bool ready_{false};
};

class DecayedIntensity {
public:
    explicit DecayedIntensity(double decay_per_second = 2.0) : beta_(decay_per_second) {}
    double update(std::uint64_t t_ns, double mark) {
        if (ready_ && t_ns > last_t_) {
            const double dt = static_cast<double>(t_ns - last_t_) / 1e9;
            value_ *= std::exp(-beta_ * dt);
        }
        value_ += mark;
        last_t_ = t_ns;
        ready_ = true;
        return value_;
    }
    double decay_to(std::uint64_t t_ns) {
        if (ready_ && t_ns > last_t_) {
            const double dt = static_cast<double>(t_ns - last_t_) / 1e9;
            value_ *= std::exp(-beta_ * dt);
            last_t_ = t_ns;
        }
        return value_;
    }
    double value() const { return value_; }
private:
    double beta_;
    double value_{0.0};
    std::uint64_t last_t_{0};
    bool ready_{false};
};

inline double circular_difference(double a, double b) {
    constexpr double pi = 3.14159265358979323846;
    double d = std::fmod(a - b + pi, 2.0 * pi);
    if (d < 0.0) d += 2.0 * pi;
    return d - pi;
}

inline double phase_from_jet(double centered_value, double velocity, double scale = 1.0) {
    return std::atan2(scale * velocity, centered_value);
}

inline double entropy3(double a, double b, double c) {
    const double s = std::max(1e-15, a + b + c);
    double h = 0.0;
    for (double p : {a / s, b / s, c / s}) if (p > 1e-15) h -= p * std::log(p);
    return h;
}

inline double signed_area_increment(double x0, double y0, double x1, double y1) {
    return 0.5 * (x0 * y1 - y0 * x1);
}

}  // namespace oracle
