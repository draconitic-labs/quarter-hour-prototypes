#ifndef DOGE_RING_BUFFER_H
#define DOGE_RING_BUFFER_H
#include "fixed_point.h"
#ifdef __cplusplus
#include <atomic>
#define DOGE_ATOMIC(T) std::atomic<T>
#else
#include <stdatomic.h>
#define DOGE_ATOMIC(T) _Atomic T
#endif
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef enum doge_event_kind {
    DOGE_EVENT_BOOK = 1,
    DOGE_EVENT_BBO = 2,
    DOGE_EVENT_TRADE = 3,
    DOGE_EVENT_REFERENCE = 4,
    DOGE_EVENT_LIQUIDATION = 5,
    DOGE_EVENT_KALSHI_BOOK = 6,
    DOGE_EVENT_OFFICIAL_SAMPLE = 7,
    DOGE_EVENT_RESET_BOOK = 8,
    DOGE_EVENT_HEARTBEAT = 9
} doge_event_kind;
typedef struct doge_event {
    uint64_t arrival_ns;
    uint64_t source_ns;
    uint64_t sequence;
    uint32_t source_id;
    uint16_t kind;
    uint8_t side;     /* 1 bid/buy/yes, 2 ask/sell/no */
    uint8_t flags;    /* bit 0 means signed delta is negative */
    doge_fp price;
    doge_fp quantity;
    doge_fp auxiliary_price;
    doge_fp auxiliary_quantity;
} doge_event;
typedef struct doge_spsc_ring {
    doge_event *storage;
    size_t capacity;
    DOGE_ATOMIC(size_t) head;
    DOGE_ATOMIC(size_t) tail;
    DOGE_ATOMIC(uint64_t) dropped;
} doge_spsc_ring;
int doge_ring_init(doge_spsc_ring *ring, doge_event *storage, size_t capacity);
int doge_ring_push(doge_spsc_ring *ring, const doge_event *event);
int doge_ring_pop(doge_spsc_ring *ring, doge_event *out);
size_t doge_ring_size(const doge_spsc_ring *ring);
uint64_t doge_ring_dropped(const doge_spsc_ring *ring);
#ifdef __cplusplus
}
#endif
#undef DOGE_ATOMIC
#endif
