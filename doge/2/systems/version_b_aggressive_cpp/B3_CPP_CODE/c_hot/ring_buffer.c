#include "ring_buffer.h"
int doge_ring_init(doge_spsc_ring *r, doge_event *storage, size_t capacity) {
    if (!r || !storage || capacity < 2) return -1;
    r->storage = storage; r->capacity = capacity;
    atomic_store(&r->head, 0); atomic_store(&r->tail, 0); atomic_store(&r->dropped, 0);
    return 0;
}
int doge_ring_push(doge_spsc_ring *r, const doge_event *e) {
    size_t head = atomic_load_explicit(&r->head, memory_order_relaxed);
    size_t next = (head + 1U) % r->capacity;
    if (next == atomic_load_explicit(&r->tail, memory_order_acquire)) {
        atomic_fetch_add_explicit(&r->dropped, 1, memory_order_relaxed); return 0;
    }
    r->storage[head] = *e;
    atomic_store_explicit(&r->head, next, memory_order_release);
    return 1;
}
int doge_ring_pop(doge_spsc_ring *r, doge_event *out) {
    size_t tail = atomic_load_explicit(&r->tail, memory_order_relaxed);
    if (tail == atomic_load_explicit(&r->head, memory_order_acquire)) return 0;
    *out = r->storage[tail];
    atomic_store_explicit(&r->tail, (tail + 1U) % r->capacity, memory_order_release);
    return 1;
}
size_t doge_ring_size(const doge_spsc_ring *r) {
    size_t h = atomic_load_explicit(&r->head, memory_order_acquire);
    size_t t = atomic_load_explicit(&r->tail, memory_order_acquire);
    return h >= t ? h - t : r->capacity - t + h;
}
uint64_t doge_ring_dropped(const doge_spsc_ring *r) {
    return atomic_load_explicit(&r->dropped, memory_order_relaxed);
}
