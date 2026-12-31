#include "doge/response.hpp"
#include <algorithm>
#include <cmath>
namespace doge {
RecursiveLeastSquares::RecursiveLeastSquares(double forgetting,double initial):forgetting_(forgetting){for(std::size_t i=0;i<feature_count;++i)covariance_[i][i]=initial;}
double RecursiveLeastSquares::predict(const std::array<double,feature_count>&x)const{double y=0;for(std::size_t i=0;i<feature_count;++i)y+=beta_[i]*x[i];return y;}
void RecursiveLeastSquares::update(const std::array<double,feature_count>&x,double observed){
    std::array<double,feature_count> px{};for(std::size_t i=0;i<feature_count;++i)for(std::size_t j=0;j<feature_count;++j)px[i]+=covariance_[i][j]*x[j];
    double d=forgetting_;for(std::size_t i=0;i<feature_count;++i)d+=x[i]*px[i];d=std::max(d,1e-12);std::array<double,feature_count>gain{};for(std::size_t i=0;i<feature_count;++i)gain[i]=px[i]/d;
    const double error=observed-predict(x);for(std::size_t i=0;i<feature_count;++i)beta_[i]+=gain[i]*error;
    auto updated=covariance_;for(std::size_t i=0;i<feature_count;++i)for(std::size_t j=0;j<feature_count;++j){double xp=0;for(std::size_t k=0;k<feature_count;++k)xp+=x[k]*covariance_[k][j];updated[i][j]=(covariance_[i][j]-gain[i]*xp)/forgetting_;}
    covariance_=updated;error_variance_=0.97*error_variance_+0.03*error*error;
}
double RecursiveLeastSquares::error_stddev()const{return std::sqrt(std::max(error_variance_,1e-8));}
double ChangePointDetector::update(double innovation,double scale){scale=std::max(scale,1e-6);const double z=innovation/scale,allowance=0.20;positive_=std::max(0.0,positive_+z-allowance);negative_=std::max(0.0,negative_-z-allowance);if(score()>12){positive_*=0.5;negative_*=0.5;}return score();}
AggressiveResponseModel::AggressiveResponseModel():models_{RecursiveLeastSquares(0.993,60),RecursiveLeastSquares(0.996,80),RecursiveLeastSquares(0.998,100)}{}
std::array<double,RecursiveLeastSquares::feature_count>AggressiveResponseModel::features(const FairState&f,const ReferenceState&r,const KalshiBook&b)const{
    const double market_p=std::clamp(0.5*(b.yes_bid()+b.yes_ask()),1e-4,1-1e-4);const double market_logit=std::log(market_p/(1-market_p));
    return{1.0,f.yes_log_odds-market_logit,std::clamp(f.probability_velocity,-2.0,2.0),std::clamp(f.probability_acceleration,-20.0,20.0),std::clamp(r.derivative_lead*1000,-5.0,5.0),std::clamp(r.book_pressure,-1.0,1.0),std::clamp(r.signed_flow*1e-5,-2.0,2.0),std::clamp(r.constituent_agreement,0.0,1.0),std::clamp(f.boundary_sensitivity*1e-6,0.0,5.0)};
}
std::vector<ResponseForecast>AggressiveResponseModel::forecast(const FairState&f,const ReferenceState&r,const KalshiBook&b,std::uint64_t now){
    mature(now,b.yes_bid());auto x=features(f,r,b);change_detector_.update(x[1]-previous_gap_,std::max(f.forecast_stddev,0.01));previous_gap_=x[1];std::vector<ResponseForecast>out;out.reserve(3);
    for(std::size_t i=0;i<3;++i){double change=models_[i].predict(x);if(std::abs(change)<1e-9){const double speed=i==0?0.22:(i==1?0.48:0.74);change=speed*x[1]+horizons_[i]*(0.35*x[2]+0.08*x[3])+0.004*x[4]+0.003*x[5];}
        const double p0=std::clamp(b.yes_bid(),0.001,0.999),l0=std::log(p0/(1-p0)),p=1/(1+std::exp(-(l0+change))),spread=std::max(0.001,b.yes_ask()-b.yes_bid());
        out.push_back({horizons_[i],std::clamp(p-0.35*spread,0.001,0.999),models_[i].error_stddev(),std::clamp(1-p-0.35*spread,0.001,0.999),models_[i].error_stddev(),change,x[1]});
        pending_.push_back({now+static_cast<std::uint64_t>(horizons_[i]*1e9),b.yes_bid(),x,i});}
    while(pending_.size()>10000)pending_.pop_front();return out;
}
void AggressiveResponseModel::mature(std::uint64_t now,double current){while(!pending_.empty()&&pending_.front().maturity_ns<=now){auto item=pending_.front();pending_.pop_front();const double o=std::clamp(item.origin_yes_bid,0.001,0.999),c=std::clamp(current,0.001,0.999);models_[item.model_index].update(item.features,std::log(c/(1-c))-std::log(o/(1-o)));}}
}
