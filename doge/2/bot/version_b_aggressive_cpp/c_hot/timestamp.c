#define _POSIX_C_SOURCE 200809L
#include "timestamp.h"
#include <time.h>
static uint64_t read_clock(clockid_t id) {
    struct timespec ts;
    if (clock_gettime(id, &ts) != 0) return 0;
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}
uint64_t doge_monotonic_raw_ns(void) { return read_clock(CLOCK_MONOTONIC_RAW); }
uint64_t doge_realtime_ns(void) { return read_clock(CLOCK_REALTIME); }
