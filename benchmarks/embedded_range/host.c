// Keep output outside the timed section of a cold-handle range scan.
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

typedef unsigned long long U;
static U start,times[512];

U permuted(void) {
    const char *v=getenv("KV_PERMUTED");
    return v && atoi(v)==1;
}

void sample(U i) {
    U t=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    if (!i) { start=t; return; }
    if (i>512) abort();
    times[i-1]=t-start;
    if (i==512) for (int j=0;j<512;j++) printf("%llu\n",times[j]);
}
