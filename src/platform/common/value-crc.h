#pragma once
#include <stdint.h>
#include <string.h>
#include <zlib.h>

// Short values use the same IEEE CRC-32 as zlib. The word intrinsics
// consume low bytes first. memcpy also handles unaligned input.
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#include <arm_acle.h>
#endif
static inline uint32_t value_crc(const unsigned char *p, unsigned n) {
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    if (n<=64) {
        uint32_t c=UINT32_MAX;
        for (; n>=8; n-=8,p+=8) {
            uint64_t v;
            memcpy(&v,p,8);
            c=__crc32d(c,v);
        }
        if (n&4) {
            uint32_t v;
            memcpy(&v,p,4);
            c=__crc32w(c,v);
            p+=4;
        }
        if (n&2) {
            uint16_t v;
            memcpy(&v,p,2);
            c=__crc32h(c,v);
            p+=2;
        }
        if (n&1) c=__crc32b(c,*p);
        return ~c;
    }
#endif
    return (uint32_t)crc32(0,p,n);
}
