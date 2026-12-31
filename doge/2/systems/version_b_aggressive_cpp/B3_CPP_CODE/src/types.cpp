#include "doge/types.hpp"

#include <algorithm>

namespace doge {
namespace {
doge_fp fp(double value) { return doge_fp_from_double(value); }
double dec(doge_fp value) { return doge_fp_to_double(value); }
}

double KalshiBook::yes_bid() const {
    return yes_book.bid_count ? dec(yes_book.bids[0].price) : 0.0;
}

double KalshiBook::yes_ask() const {
    return yes_book.ask_count ? dec(yes_book.asks[0].price) : 1.0;
}

double KalshiBook::no_bid() const { return std::max(0.0, 1.0 - yes_ask()); }
double KalshiBook::no_ask() const { return std::min(1.0, 1.0 - yes_bid()); }

double KalshiBook::executable_buy(ContractSide side, double quantity, double *filled) const {
    doge_fp filled_fp{};
    double result = 0.0;
    if (side == ContractSide::Yes) {
        result = dec(doge_book_executable(&yes_book, 1, fp(quantity), &filled_fp));
    } else if (side == ContractSide::No) {
        const doge_fp yes_bid_price = doge_book_executable(&yes_book, 0, fp(quantity), &filled_fp);
        result = yes_bid_price ? 1.0 - dec(yes_bid_price) : 0.0;
    }
    if (filled) *filled = dec(filled_fp);
    return result;
}

double KalshiBook::executable_reduce(ContractSide held_side, double quantity, double *filled) const {
    // Kalshi V2 reduction is an opposite-side buy with reduce_only=true.
    const ContractSide complement = held_side == ContractSide::Yes ? ContractSide::No :
                                    held_side == ContractSide::No ? ContractSide::Yes : ContractSide::Flat;
    return executable_buy(complement, quantity, filled);
}

const char *to_string(ContractSide side) {
    switch (side) {
        case ContractSide::Yes: return "Yes";
        case ContractSide::No: return "No";
        default: return "Flat";
    }
}

const char *to_string(TimeInForce tif) {
    switch (tif) {
        case TimeInForce::FillOrKill: return "fill_or_kill";
        case TimeInForce::GoodTillCanceled: return "good_till_canceled";
        default: return "immediate_or_cancel";
    }
}

const char *to_string(SemanticAction action) {
    switch (action) {
        case SemanticAction::AcquireYes: return "AcquireYes";
        case SemanticAction::ReduceYes: return "ReduceYes";
        case SemanticAction::AcquireNo: return "AcquireNo";
        case SemanticAction::ReduceNo: return "ReduceNo";
        case SemanticAction::CancelExposureIncreasing: return "CancelExposureIncreasing";
        default: return "None";
    }
}

} // namespace doge
