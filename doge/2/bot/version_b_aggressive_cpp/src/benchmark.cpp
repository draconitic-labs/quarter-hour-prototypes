#include "doge/benchmark.hpp"
#include <algorithm>
#include <cmath>
#include <vector>
namespace doge {
namespace {
SourceDefinition def(SourceId id, EvidenceFamily family, const char *name, std::uint64_t stale) {
    return SourceDefinition{id, family, name, "", true, false, stale};
}
}
ConstituentMesh::ConstituentMesh() {
    auto add = [&](SourceId id, EvidenceFamily family, const char *name, std::uint64_t stale) {
        VenueState v; v.definition = def(id, family, name, stale); doge_book_clear(&v.book);
        venues_.emplace(static_cast<std::uint32_t>(id), std::move(v));
    };
    add(SourceId::Coinbase, EvidenceFamily::ConstituentSpot, "Coinbase", 2'000'000'000ULL);
    add(SourceId::Gemini, EvidenceFamily::ConstituentSpot, "Gemini", 2'000'000'000ULL);
    add(SourceId::Kraken, EvidenceFamily::ConstituentSpot, "Kraken", 2'000'000'000ULL);
    add(SourceId::BinanceFutures, EvidenceFamily::Derivative, "Binance perpetual", 1'000'000'000ULL);
    add(SourceId::Bybit, EvidenceFamily::Derivative, "Bybit perpetual", 1'000'000'000ULL);
    add(SourceId::Pyth, EvidenceFamily::AggregateOracle, "Pyth", 4'000'000'000ULL);
    add(SourceId::CfOfficial, EvidenceFamily::OfficialReference, "CF official", 3'000'000'000ULL);
}
VenueState *ConstituentMesh::venue(SourceId source) {
    auto it = venues_.find(static_cast<std::uint32_t>(source)); return it == venues_.end() ? nullptr : &it->second;
}
const VenueState *ConstituentMesh::venue(SourceId source) const {
    auto it = venues_.find(static_cast<std::uint32_t>(source)); return it == venues_.end() ? nullptr : &it->second;
}
void ConstituentMesh::reset(SourceId source) { if (auto *v = venue(source)) { doge_book_clear(&v->book); v->sequence_valid = true; } }
void ConstituentMesh::set_connected(SourceId source, bool connected) { if (auto *v = venue(source)) v->connected = connected; }
void ConstituentMesh::apply(const doge_event &e) {
    auto *v = venue(static_cast<SourceId>(e.source_id)); if (!v) return;
    v->connected = true; v->last_arrival_ns = e.arrival_ns; v->last_source_ns = e.source_ns;
    if (e.sequence && v->sequence && e.sequence < v->sequence) v->sequence_valid = false;
    if (e.sequence > v->sequence) v->sequence = e.sequence;
    switch (e.kind) {
        case DOGE_EVENT_RESET_BOOK: doge_book_clear(&v->book); break;
        case DOGE_EVENT_BOOK: doge_book_update(&v->book, e.side == 1, e.price, e.quantity, e.sequence, e.arrival_ns); break;
        case DOGE_EVENT_BBO: doge_book_set_bbo(&v->book, e.price, e.quantity, e.auxiliary_price, e.auxiliary_quantity, e.sequence, e.arrival_ns); break;
        case DOGE_EVENT_REFERENCE:
        case DOGE_EVENT_OFFICIAL_SAMPLE: doge_book_set_bbo(&v->book, e.price, DOGE_FP_SCALE, e.price, DOGE_FP_SCALE, e.sequence, e.arrival_ns); break;
        case DOGE_EVENT_TRADE:
        case DOGE_EVENT_LIQUIDATION: {
            const double signed_quantity = doge_fp_to_double(e.quantity) * (e.side == 1 ? 1.0 : -1.0);
            const double flow_alpha = e.kind == DOGE_EVENT_LIQUIDATION ? 0.10 : 0.06;
            v->signed_trade_flow = (1.0 - flow_alpha) * v->signed_trade_flow + flow_alpha * signed_quantity;
            v->trade_burst = 0.90 * v->trade_burst + 0.10 * std::abs(signed_quantity);
            break;
        }
        default: break;
    }
}
double ConstituentMesh::venue_level(const VenueState &v) const {
    doge_fp level = doge_book_microprice(&v.book); if (!level) level = doge_book_mid(&v.book); return doge_fp_to_double(level);
}
double ConstituentMesh::venue_depth(const VenueState &v) const {
    double dollars = 0.0;
    for (std::size_t i=0; i<v.book.bid_count && i<12; ++i) dollars += doge_fp_to_double(v.book.bids[i].price) * doge_fp_to_double(v.book.bids[i].quantity);
    for (std::size_t i=0; i<v.book.ask_count && i<12; ++i) dollars += doge_fp_to_double(v.book.asks[i].price) * doge_fp_to_double(v.book.asks[i].quantity);
    return dollars;
}
double ConstituentMesh::freshness(const VenueState &v, std::uint64_t now_ns) const {
    if (!v.connected || !v.last_arrival_ns) return 0.0;
    if (now_ns <= v.last_arrival_ns) return 1.0;
    const double age = static_cast<double>(now_ns - v.last_arrival_ns);
    const double scale = static_cast<double>(v.definition.stale_after_ns);
    return age >= 4.0 * scale ? 0.0 : std::exp(-age / scale);
}
void ConstituentMesh::push_history(std::uint64_t ns, double level) {
    history_[history_head_] = {ns, level}; history_head_ = (history_head_ + 1) % history_.size(); history_size_ = std::min(history_size_ + 1, history_.size());
}
ReferenceState ConstituentMesh::reconstruct(std::uint64_t now_ns) {
    ReferenceState out; struct Observation { SourceId id; double level; double weight; };
    std::vector<Observation> observations;
    for (SourceId id : {SourceId::Coinbase, SourceId::Gemini, SourceId::Kraken}) {
        auto *v = venue(id); if (!v) continue; const double level = venue_level(*v); if (level <= 0) continue;
        const double spread = (v->book.bid_count && v->book.ask_count) ?
            doge_fp_to_double(v->book.asks[0].price - v->book.bids[0].price) : level * 0.002;
        const double depth = std::max(venue_depth(*v), 1.0);
        const double lambda = 1.0 / (0.3 * depth); // public methodology-inspired 30% depth scale, not claimed exact reproduction.
        double weight = freshness(*v, now_ns) * (1.0 - std::exp(-lambda * depth)) /
                        std::sqrt(std::max(spread / level, 1e-7));
        observations.push_back({id, level, weight});
    }
    if (observations.empty()) return out;
    std::vector<double> levels; for (const auto &o : observations) levels.push_back(o.level);
    std::sort(levels.begin(), levels.end()); const double median = levels[levels.size()/2];
    double numerator = 0.0, denominator = 0.0;
    for (std::size_t i=0; i<observations.size(); ++i) {
        auto &o = observations[i]; const double residual = std::log(o.level / median);
        o.weight /= std::max(1.0, std::abs(residual) / 0.0015); // bounded influence during venue divergence.
        numerator += o.level * o.weight; denominator += o.weight;
        out.constituent_levels[i] = o.level; out.constituent_weights[i] = o.weight;
    }
    out.level = denominator > 0 ? numerator / denominator : median;
    double variance = 0.0;
    for (const auto &o : observations) { const double r = std::log(o.level/out.level); variance += o.weight*r*r; }
    out.dispersion = denominator > 0 ? std::sqrt(variance/denominator) : 0.0;
    out.constituent_agreement = std::exp(-out.dispersion / 0.001);
    if (previous_level_ > 0 && out.level > 0) {
        const double ret = std::log(out.level/previous_level_); ewma_variance_ = 0.97*ewma_variance_ + 0.03*ret*ret;
    }
    previous_level_ = out.level; push_history(now_ns, out.level);
    auto historical = [&](double seconds) {
        const auto target = now_ns - static_cast<std::uint64_t>(seconds*1e9); double value = out.level;
        for (std::size_t n=0; n<history_size_; ++n) {
            const auto index = (history_head_ + history_.size() - 1 - n) % history_.size(); value = history_[index].level;
            if (history_[index].ns <= target) break;
        }
        return value;
    };
    const double old = historical(1.0); out.drift_per_second = old > 0 ? std::log(out.level/old) : 0.0;
    out.volatility_per_sqrt_second = std::sqrt(std::max(ewma_variance_, 1e-12));
    double pressure=0, flow=0, fresh_count=0;
    for (SourceId id : {SourceId::Coinbase, SourceId::Gemini, SourceId::Kraken}) {
        const auto *v=venue(id); if(!v) continue; const double f=freshness(*v,now_ns); if(f<=0) continue;
        pressure += f*doge_book_imbalance(&v->book,5); flow += f*v->signed_trade_flow; fresh_count += f;
    }
    out.book_pressure = fresh_count > 0 ? std::clamp(pressure/fresh_count,-1.0,1.0) : 0.0; out.signed_flow = flow;
    double derivative_level=0, derivative_weight=0, derivative_flow=0;
    for (SourceId id : {SourceId::BinanceFutures,SourceId::Bybit}) {
        const auto *v=venue(id); if(!v) continue; const double f=freshness(*v,now_ns), level=venue_level(*v);
        if(f>0 && level>0){ derivative_level += f*level; derivative_weight += f; derivative_flow += f*v->signed_trade_flow; }
    }
    if (derivative_weight>0) {
        derivative_level/=derivative_weight; const double residual=std::log(derivative_level/out.level);
        derivative_basis_=0.8*derivative_basis_+0.2*residual; out.derivative_lead=residual-derivative_basis_+1e-6*derivative_flow;
    }
    if (const auto *official=venue(SourceId::CfOfficial)) { const double level=venue_level(*official); if(level>0&&freshness(*official,now_ns)>0) out.official_residual=std::log(level/out.level); }
    out.jump_score=std::abs(out.drift_per_second)/std::max(out.volatility_per_sqrt_second,1e-8); out.arrival_ns=now_ns; return out;
}
}
