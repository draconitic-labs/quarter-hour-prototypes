#ifndef DOGE_BOOK_KERNEL_H
#define DOGE_BOOK_KERNEL_H
#include "fixed_point.h"
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
#define DOGE_BOOK_CAPACITY 64
typedef struct doge_level { doge_fp price; doge_fp quantity; } doge_level;
typedef struct doge_book {
    doge_level bids[DOGE_BOOK_CAPACITY];
    doge_level asks[DOGE_BOOK_CAPACITY];
    uint16_t bid_count;
    uint16_t ask_count;
    uint64_t sequence;
    uint64_t arrival_ns;
} doge_book;
void doge_book_clear(doge_book *book);
int doge_book_update(doge_book *book, int is_bid, doge_fp price, doge_fp quantity,
                     uint64_t sequence, uint64_t arrival_ns);
int doge_book_set_bbo(doge_book *book, doge_fp bid_price, doge_fp bid_quantity,
                      doge_fp ask_price, doge_fp ask_quantity,
                      uint64_t sequence, uint64_t arrival_ns);
doge_fp doge_book_mid(const doge_book *book);
doge_fp doge_book_microprice(const doge_book *book);
double doge_book_imbalance(const doge_book *book, size_t levels);
doge_fp doge_book_executable(const doge_book *book, int buying,
                             doge_fp requested_quantity, doge_fp *filled_quantity);
doge_fp doge_book_quantity_at(const doge_book *book, int is_bid, doge_fp price);
#ifdef __cplusplus
}
#endif
#endif
