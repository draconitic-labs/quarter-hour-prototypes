#include "doge/probability.hpp"
#include <algorithm>
#include <cmath>
namespace doge {
namespace { double logit(double p){ p=std::clamp(p,1e-6,1.0-1e-6); return std::log(p/(1-p)); } }
FairState AggressiveProbabilityModel::evaluate(const ReferenceState &r,const SettlementGeometry &s,
                                                const ContractMetadata &m,std::int64_t now_ms) {
    FairState out; if(r.level<=0||s.opening_rounded()<=0||m.close_unix_ms<=0) return out;
    const double remaining_seconds=std::max(0.0,(m.close_unix_ms-now_ms)/1000.0); double probability=0.5,sensitivity=0.0;
    if(remaining_seconds<=60.0||s.locked_official_count()>0){
        const std::size_t remaining=SettlementGeometry::sample_count-s.locked_official_count();
        const double mean=r.level*std::exp(r.drift_per_second*std::max(1.0,remaining/2.0)+0.35*r.derivative_lead+0.00002*r.book_pressure);
        const double variance=std::pow(r.level*std::max(r.volatility_per_sqrt_second,1e-7),2);
        probability=final_window_yes_probability(s,mean,variance);
        if(auto required=s.required_remaining_average()){
            const double sigma_mean=std::sqrt(variance/std::max<std::size_t>(1,remaining)); sensitivity=1.0/std::max(sigma_mean,std::abs(mean-*required)+1e-9);
        }
    } else {
        const double horizon=std::max(1.0,remaining_seconds-30.0);
        const double expected_log=std::log(r.level)+r.drift_per_second*horizon+0.55*r.derivative_lead+0.00010*r.book_pressure+0.0000005*r.signed_flow;
        const double sigma=std::max(r.volatility_per_sqrt_second*std::sqrt(horizon+20.0),1e-7);
        const double z=(expected_log-std::log(s.opening_rounded()))/sigma; probability=normal_cdf(z);
        sensitivity=std::exp(-0.5*z*z)/(std::sqrt(2.0*3.14159265358979323846)*sigma);
    }
    probability=std::clamp(probability,1e-6,1.0-1e-6); double dt=0;
    if(previous_arrival_ns_&&r.arrival_ns>previous_arrival_ns_)dt=(r.arrival_ns-previous_arrival_ns_)/1e9;
    const double velocity=dt>0?(probability-previous_probability_)/dt:0; const double acceleration=dt>0?(velocity-previous_velocity_)/dt:0;
    previous_probability_=probability; previous_velocity_=velocity; previous_arrival_ns_=r.arrival_ns;
    out.yes_probability=probability; out.yes_log_odds=logit(probability); out.probability_velocity=velocity; out.probability_acceleration=acceleration;
    out.boundary_sensitivity=sensitivity; out.forecast_stddev=std::clamp(0.015+4*r.dispersion+0.01*std::min(r.jump_score,5.0),0.01,0.25); out.defined=true; return out;
}
}
