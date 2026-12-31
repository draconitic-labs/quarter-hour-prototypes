#pragma once
#include "doge/types.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <vector>
namespace doge {
class RecursiveLeastSquares {
public:
    static constexpr std::size_t feature_count=9;
    RecursiveLeastSquares(double forgetting=0.995,double initial_variance=100.0);
    [[nodiscard]] double predict(const std::array<double,feature_count>&x) const;
    void update(const std::array<double,feature_count>&x,double observed);
    [[nodiscard]] double error_stddev() const;
private:
    double forgetting_; std::array<double,feature_count> beta_{};
    std::array<std::array<double,feature_count>,feature_count> covariance_{}; double error_variance_{0.01};
};
class ChangePointDetector {
public: double update(double innovation,double scale); [[nodiscard]] double score()const{return std::max(positive_,negative_);} private: double positive_{},negative_{};
};
struct FrozenForecast { std::uint64_t maturity_ns{}; double origin_yes_bid{}; std::array<double,RecursiveLeastSquares::feature_count> features{}; std::size_t model_index{}; };
class AggressiveResponseModel {
public:
    AggressiveResponseModel();
    [[nodiscard]] std::vector<ResponseForecast> forecast(const FairState&,const ReferenceState&,const KalshiBook&,std::uint64_t now_ns);
    void mature(std::uint64_t now_ns,double current_yes_bid);
    [[nodiscard]] double change_score()const{return change_detector_.score();}
private:
    [[nodiscard]] std::array<double,RecursiveLeastSquares::feature_count> features(const FairState&,const ReferenceState&,const KalshiBook&)const;
    std::array<double,3> horizons_{0.10,0.40,1.50}; std::array<RecursiveLeastSquares,3> models_; std::deque<FrozenForecast> pending_; ChangePointDetector change_detector_; double previous_gap_{};
};
}
