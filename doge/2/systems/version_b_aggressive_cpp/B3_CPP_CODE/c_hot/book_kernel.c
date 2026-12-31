#include "book_kernel.h"
#include <string.h>
void doge_book_clear(doge_book *b) { if (b) memset(b, 0, sizeof(*b)); }
static int better(int is_bid, doge_fp a, doge_fp b) { return is_bid ? a > b : a < b; }
static int update_side(doge_level *levels, uint16_t *count, int is_bid,
                       doge_fp price, doge_fp quantity) {
    uint16_t n = *count, i = 0;
    while (i < n && levels[i].price != price && better(is_bid, levels[i].price, price)) ++i;
    if (i < n && levels[i].price == price) {
        if (quantity == 0) {
            if (i + 1U < n) memmove(&levels[i], &levels[i + 1U], (n - i - 1U) * sizeof(*levels));
            --n;
        } else levels[i].quantity = quantity;
    } else if (quantity > 0 && i < DOGE_BOOK_CAPACITY) {
        if (n < DOGE_BOOK_CAPACITY) ++n;
        if (i + 1U < n) memmove(&levels[i + 1U], &levels[i], (n - i - 1U) * sizeof(*levels));
        levels[i].price = price; levels[i].quantity = quantity;
    }
    *count = n; return 1;
}
int doge_book_update(doge_book *b, int is_bid, doge_fp price, doge_fp quantity,
                     uint64_t sequence, uint64_t arrival_ns) {
    if (!b || price <= 0 || quantity < 0) return -1;
    int r = is_bid ? update_side(b->bids, &b->bid_count, 1, price, quantity)
                   : update_side(b->asks, &b->ask_count, 0, price, quantity);
    if (sequence > b->sequence) b->sequence = sequence;
    b->arrival_ns = arrival_ns; return r;
}
int doge_book_set_bbo(doge_book *b, doge_fp bp, doge_fp bq, doge_fp ap, doge_fp aq,
                      uint64_t seq, uint64_t ns) {
    if (!b || bp <= 0 || ap <= 0 || bq < 0 || aq < 0) return -1;
    b->bid_count = bq > 0; b->ask_count = aq > 0;
    if (b->bid_count) b->bids[0] = (doge_level){bp,bq};
    if (b->ask_count) b->asks[0] = (doge_level){ap,aq};
    b->sequence = seq; b->arrival_ns = ns; return 1;
}
doge_fp doge_book_mid(const doge_book *b) {
    if (!b || !b->bid_count || !b->ask_count) return 0;
    return (b->bids[0].price + b->asks[0].price) / 2;
}
doge_fp doge_book_microprice(const doge_book *b) {
    if (!b || !b->bid_count || !b->ask_count) return 0;
    doge_fp total = b->bids[0].quantity + b->asks[0].quantity;
    if (total <= 0) return doge_book_mid(b);
    __int128 n = (__int128)b->asks[0].price * b->bids[0].quantity +
                 (__int128)b->bids[0].price * b->asks[0].quantity;
    return (doge_fp)(n / total);
}
double doge_book_imbalance(const doge_book *b, size_t levels) {
    if (!b) return 0.0;
    long double bid = 0, ask = 0;
    if (!levels || levels > DOGE_BOOK_CAPACITY) levels = DOGE_BOOK_CAPACITY;
    for (size_t i=0; i<b->bid_count && i<levels; ++i) bid += b->bids[i].quantity;
    for (size_t i=0; i<b->ask_count && i<levels; ++i) ask += b->asks[i].quantity;
    return bid + ask > 0 ? (double)((bid-ask)/(bid+ask)) : 0.0;
}
doge_fp doge_book_executable(const doge_book *b, int buying, doge_fp requested,
                             doge_fp *filled_out) {
    if (filled_out) *filled_out = 0;
    if (!b || requested <= 0) return 0;
    const doge_level *levels = buying ? b->asks : b->bids;
    uint16_t count = buying ? b->ask_count : b->bid_count;
    doge_fp remain = requested, filled = 0; __int128 notional = 0;
    for (uint16_t i=0; i<count && remain>0; ++i) {
        doge_fp take = levels[i].quantity < remain ? levels[i].quantity : remain;
        notional += (__int128)levels[i].price * take;
        filled += take; remain -= take;
    }
    if (filled_out) *filled_out = filled;
    return filled ? (doge_fp)(notional / filled) : 0;
}
doge_fp doge_book_quantity_at(const doge_book *b, int is_bid, doge_fp price) {
    if (!b) return 0;
    const doge_level *levels = is_bid ? b->bids : b->asks;
    uint16_t n = is_bid ? b->bid_count : b->ask_count;
    for (uint16_t i=0; i<n; ++i) if (levels[i].price == price) return levels[i].quantity;
    return 0;
}
