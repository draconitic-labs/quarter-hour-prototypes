#include "doge/execution.hpp"
#include "doge/kalshi_client.hpp"
#include <algorithm>
namespace doge {
OrderResult MockOrderTransport::submit(const OrderRequest&r){requests.push_back(r);return{true,true,r.quantity,0,r.price,0,"mock-"+std::to_string(requests.size()),{}};}
bool MockOrderTransport::cancel_exposure_increasing(std::string*){return true;}
OrderResult LiveOrderTransport::submit(const OrderRequest&r){
    auto result=client_.submit(r);
    if(result.accepted&&!result.definitive&&!r.reduce_only&&!result.exchange_order_id.empty())
        open_exposure_order_ids_.push_back(result.exchange_order_id);
    return result;
}
bool LiveOrderTransport::cancel_exposure_increasing(std::string*error){
    bool all_cancelled=true;
    std::string combined;
    for(const auto&id:open_exposure_order_ids_){
        std::string one_error;
        if(!client_.cancel(id,&one_error)){
            all_cancelled=false;
            if(!combined.empty())combined+="; ";
            combined+=id+": "+one_error;
        }
    }
    if(all_cancelled)open_exposure_order_ids_.clear();
    if(error)*error=combined;
    return all_cancelled;
}
SellFirstExecutionOwner::SellFirstExecutionOwner(OrderTransport&t,std::string ticker):transport_(t),market_ticker_(std::move(ticker)){}
OrderRequest SellFirstExecutionOwner::acquire_request(ContractSide side,double quantity,double price,TimeInForce tif)const{return{side==ContractSide::Yes?SemanticAction::AcquireYes:SemanticAction::AcquireNo,market_ticker_,side,quantity,price,tif,false,random_client_order_id()};}
OrderRequest SellFirstExecutionOwner::reduce_request(ContractSide held,double quantity,double complement_price,TimeInForce tif)const{const auto complement=held==ContractSide::Yes?ContractSide::No:ContractSide::Yes;return{held==ContractSide::Yes?SemanticAction::ReduceYes:SemanticAction::ReduceNo,market_ticker_,complement,quantity,complement_price,tif,true,random_client_order_id()};}
void SellFirstExecutionOwner::apply_acquisition(ContractSide side,const OrderResult&r,double requested_price){if(r.filled_quantity<=0)return;const double old=position_.quantity;position_.average_entry_price=(position_.average_entry_price*old+r.average_price*r.filled_quantity)/(old+r.filled_quantity);position_.quantity+=r.filled_quantity;position_.side=side;phase_=side==ContractSide::Yes?ExecutionPhase::LongYes:ExecutionPhase::LongNo;}
void SellFirstExecutionOwner::apply_reduction(const OrderResult&r){if(r.filled_quantity<=0)return;position_.quantity=std::max(0.0,position_.quantity-r.filled_quantity);if(position_.quantity<=1e-9){position_.side=ContractSide::Flat;position_.average_entry_price=0;phase_=ExecutionPhase::Flat;}}
OrderResult SellFirstExecutionOwner::acquire(ContractSide side,double quantity,double price,TimeInForce tif){auto result=transport_.submit(acquire_request(side,quantity,price,tif));if(result.accepted)apply_acquisition(side,result,price);else last_error_=result.error;if(!result.definitive)phase_=ExecutionPhase::Ambiguous;return result;}
OrderResult SellFirstExecutionOwner::reduce(double quantity,double price,TimeInForce tif){if(position_.side==ContractSide::Flat)return{true,true,0,0,0,0,"",{}};phase_=position_.side==ContractSide::Yes?ExecutionPhase::ReducingYes:ExecutionPhase::ReducingNo;auto result=transport_.submit(reduce_request(position_.side,quantity,price,tif));if(result.accepted)apply_reduction(result);else last_error_=result.error;if(!result.definitive||result.remaining_quantity>1e-9)phase_=ExecutionPhase::Ambiguous;return result;}
OrderResult SellFirstExecutionOwner::apply_target(const Target&target,const std::function<Target()>&refresh){last_error_.clear();if(phase_==ExecutionPhase::Ambiguous)return{false,false,0,position_.quantity,0,0,"","position is ambiguous; reconciliation is required before acquisition"};if(position_.side==ContractSide::Flat){if(target.side==ContractSide::Flat||target.quantity<=0)return{true,true,0,0,0,0,"",{}};return acquire(target.side,target.quantity,target.limit_price,target.time_in_force);}if(target.side==position_.side){if(target.quantity>position_.quantity+1e-9)return acquire(target.side,target.quantity-position_.quantity,target.limit_price,target.time_in_force);if(target.quantity+1e-9<position_.quantity)return reduce(position_.quantity-target.quantity,target.reduce_limit_price,target.time_in_force);return{true,true,0,0,0,0,"",{}};}std::string error;if(!transport_.cancel_exposure_increasing(&error)){last_error_=error;return{false,false,0,position_.quantity,0,0,"",error};}const double reduction_price=target.reduce_limit_price>0?target.reduce_limit_price:0.9999;auto reduction=reduce(position_.quantity,reduction_price,TimeInForce::ImmediateOrCancel);if(phase_!=ExecutionPhase::Flat||position_.side!=ContractSide::Flat)return reduction;const Target newest=refresh?refresh():target;if(newest.side==ContractSide::Flat||newest.quantity<=0)return reduction;return acquire(newest.side,newest.quantity,newest.limit_price,newest.time_in_force);}
void SellFirstExecutionOwner::reconcile(const PositionState&state){position_=state;phase_=state.side==ContractSide::Yes?ExecutionPhase::LongYes:state.side==ContractSide::No?ExecutionPhase::LongNo:ExecutionPhase::Flat;last_error_.clear();}
}
