#pragma once
#include "doge/types.hpp"
#include <functional>
#include <string>
#include <vector>
namespace doge {
class OrderTransport {
public: virtual ~OrderTransport()=default;virtual OrderResult submit(const OrderRequest&)=0;virtual bool cancel_exposure_increasing(std::string*error)=0;};
class MockOrderTransport final:public OrderTransport {
public: OrderResult submit(const OrderRequest&)override;bool cancel_exposure_increasing(std::string*error)override;std::vector<OrderRequest>requests;
};
class KalshiClient;
class LiveOrderTransport final:public OrderTransport {
public: explicit LiveOrderTransport(KalshiClient&client):client_(client){}OrderResult submit(const OrderRequest&)override;bool cancel_exposure_increasing(std::string*error)override;
private:
    KalshiClient&client_;
    std::vector<std::string> open_exposure_order_ids_;
};
enum class ExecutionPhase { Flat,LongYes,LongNo,ReducingYes,ReducingNo,Ambiguous };
class SellFirstExecutionOwner {
public:
    SellFirstExecutionOwner(OrderTransport&transport,std::string market_ticker);
    [[nodiscard]] const PositionState&position()const{return position_;}
    [[nodiscard]] ExecutionPhase phase()const{return phase_;}
    [[nodiscard]] std::string last_error()const{return last_error_;}
    OrderResult apply_target(const Target&target,const std::function<Target()>&refresh_target);
    void reconcile(const PositionState&authoritative);
private:
    [[nodiscard]] OrderRequest acquire_request(ContractSide side,double quantity,double price,TimeInForce tif)const;
    [[nodiscard]] OrderRequest reduce_request(ContractSide held,double quantity,double complement_price,TimeInForce tif)const;
    OrderResult acquire(ContractSide side,double quantity,double price,TimeInForce tif);
    OrderResult reduce(double quantity,double price,TimeInForce tif);
    void apply_acquisition(ContractSide side,const OrderResult&result,double requested_price);
    void apply_reduction(const OrderResult&result);
    OrderTransport&transport_;std::string market_ticker_;PositionState position_;ExecutionPhase phase_{ExecutionPhase::Flat};std::string last_error_;
};
}
