#include "fixed_point.h"
#include <ctype.h>
#include <limits.h>
#include <math.h>
#include <stdio.h>

int doge_fp_parse(const char *s, doge_fp *out) {
    if (!s || !out) return -1;
    while (isspace((unsigned char)*s)) ++s;
    int neg = 0;
    if (*s == '-' || *s == '+') { neg = *s == '-'; ++s; }
    if (!isdigit((unsigned char)*s) && *s != '.') return -2;
    __int128 whole = 0;
    while (isdigit((unsigned char)*s)) {
        whole = whole * 10 + (*s++ - '0');
        if (whole > INT64_MAX / DOGE_FP_SCALE) return -3;
    }
    __int128 frac = 0;
    unsigned digits = 0;
    int round_digit = -1;
    if (*s == '.') {
        ++s;
        while (isdigit((unsigned char)*s)) {
            if (digits < 8) { frac = frac * 10 + (*s - '0'); ++digits; }
            else if (round_digit < 0) round_digit = *s - '0';
            ++s;
        }
    }
    while (digits++ < 8) frac *= 10;
    while (isspace((unsigned char)*s)) ++s;
    if (*s) return -4;
    __int128 value = whole * DOGE_FP_SCALE + frac + (round_digit >= 5);
    if (neg) value = -value;
    if (value > INT64_MAX || value < INT64_MIN) return -5;
    *out = (doge_fp)value;
    return 0;
}

int doge_fp_format(doge_fp value, char *buffer, size_t size, unsigned decimals) {
    if (!buffer || size == 0 || decimals > 8) return -1;
    int neg = value < 0;
    uint64_t mag = neg ? (uint64_t)(-(value + 1)) + 1U : (uint64_t)value;
    uint64_t whole = mag / DOGE_FP_SCALE;
    uint64_t frac = mag % DOGE_FP_SCALE;
    for (unsigned i = decimals; i < 8; ++i) frac /= 10U;
    int n = decimals ? snprintf(buffer, size, "%s%llu.%0*llu", neg ? "-" : "",
                                (unsigned long long)whole, (int)decimals,
                                (unsigned long long)frac)
                     : snprintf(buffer, size, "%s%llu", neg ? "-" : "",
                                (unsigned long long)whole);
    return n < 0 || (size_t)n >= size ? -2 : n;
}

doge_fp doge_fp_from_double(double value) {
    if (!isfinite(value)) return 0;
    long double scaled = (long double)value * (long double)DOGE_FP_SCALE;
    if (scaled >= INT64_MAX) return INT64_MAX;
    if (scaled <= INT64_MIN) return INT64_MIN;
    return (doge_fp)llroundl(scaled);
}

double doge_fp_to_double(doge_fp value) { return (double)value / (double)DOGE_FP_SCALE; }

doge_fp doge_fp_mul_div(doge_fp a, doge_fp b, doge_fp divisor) {
    if (!divisor) return 0;
    __int128 result = (__int128)a * (__int128)b / (__int128)divisor;
    if (result > INT64_MAX) return INT64_MAX;
    if (result < INT64_MIN) return INT64_MIN;
    return (doge_fp)result;
}
