#ifndef DOGE_TIMESTAMP_H
#define DOGE_TIMESTAMP_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
uint64_t doge_monotonic_raw_ns(void);
uint64_t doge_realtime_ns(void);
#ifdef __cplusplus
}
#endif
#endif
