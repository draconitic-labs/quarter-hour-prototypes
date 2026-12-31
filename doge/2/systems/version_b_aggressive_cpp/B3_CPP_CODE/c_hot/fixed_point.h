#ifndef DOGE_FIXED_POINT_H
#define DOGE_FIXED_POINT_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
#define DOGE_FP_SCALE INT64_C(100000000)
typedef int64_t doge_fp;
int doge_fp_parse(const char *text, doge_fp *out);
int doge_fp_format(doge_fp value, char *buffer, size_t size, unsigned decimals);
doge_fp doge_fp_from_double(double value);
double doge_fp_to_double(doge_fp value);
doge_fp doge_fp_mul_div(doge_fp a, doge_fp b, doge_fp divisor);
#ifdef __cplusplus
}
#endif
#endif
