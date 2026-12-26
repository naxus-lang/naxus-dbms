#include <malloc/malloc.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef unsigned long long U;
static int fault;
int host_interrupt(void) { return fault; }

U mode_probe(U phase) {
    static U start;
    static int baseline;
    if (phase>=1 && phase<=3) { fault=phase==3 ? 0 : (int)phase; return 0; }
    if (phase==12) {
#ifdef NX_EMBEDDED_TEST
        return 1;
#else
        return 0;
#endif
    }
    static size_t heap;
    malloc_statistics_t stats;
    if (phase==10 || phase==11) malloc_zone_statistics(NULL,&stats);
    if (phase==11) { heap=stats.size_in_use; return 0; }
    if (phase==10 && heap && stats.size_in_use>heap+65536) abort();
    U now=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    int count=0;
    off_t bytes=0;
    for (int i=3;i<256;i++) {
        struct stat st;
        if (fstat(i,&st)) continue;
        count++;
        if (!st.st_nlink && S_ISREG(st.st_mode)) {
            if (!(fcntl(i,F_GETFD)&FD_CLOEXEC) || (st.st_mode&077)) abort();
            bytes+=st.st_size;
        }
    }
    if (!phase) { baseline=count; return atoi(getenv("KV_MODE")); }
    struct rusage usage;
    getrusage(RUSAGE_SELF,&usage);
    printf("%llu %llu %ld %d %lld\n",phase,now-start,usage.ru_maxrss,count-baseline,(long long)bytes);
    fflush(stdout);
    if (phase==9 && getenv("KV_HOLD")) getchar();
    start=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    return 0;
}
