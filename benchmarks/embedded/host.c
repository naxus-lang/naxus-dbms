// Consumer-side observations only. No engine hooks or per-request output.
#include <mach/mach.h>
#include <malloc/malloc.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

typedef unsigned long long U;
enum { OPS=6, COUNT=528 };
static U samples[OPS][COUNT], used[OPS], start;
U storage_mode(void) { return atoi(getenv("KV_MODE")); }
void start_sample(void) { start=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW); }
void finish_sample(U op) {
    U elapsed=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)-start;
    if (op>=OPS || used[op]>=COUNT) abort();
    samples[op][used[op]++]=elapsed;
}

static U close_ns;
void close_timer(U end) {
    U t=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    close_ns=end ? t-close_ns : t;
}
static size_t live[5];
void live_heap(U slot) {
    malloc_statistics_t stats;
    malloc_zone_statistics(NULL,&stats);
    if (slot>=5) abort();
    live[slot]=stats.size_in_use;
}

void snapshot_usage(U point) {
    mach_task_basic_info_data_t info;
    mach_msg_type_number_t count=MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(),MACH_TASK_BASIC_INFO,(task_info_t)&info,&count)) abort();
    malloc_statistics_t stats;
    malloc_zone_statistics(NULL,&stats);
    struct rusage peak;
    if (getrusage(RUSAGE_SELF,&peak)) abort();
    U length=0, blocks=0;
    if (storage_mode()==1) {
        for (int i=3;i<256;i++) {
            struct stat st;
            if (!fstat(i,&st) && !st.st_nlink && S_ISREG(st.st_mode)) {
                length+=st.st_size;
                blocks+=st.st_blocks*512;
            }
        }
    }
    printf("%llu %llu %ld %zu %llu %llu\n",point,(U)info.resident_size,
           peak.ru_maxrss,stats.size_in_use,length,blocks);
    fflush(stdout);
    if (getchar()!='K') abort();
    if (point==17) {
        if (storage_mode()!=3)
            printf("%zu %zu %zu %zu %zu\n",live[0],live[1],live[2],live[3],live[4]);
        if (close_ns) printf("close %llu\n",close_ns);
        for (int i=0;i<OPS;i++) {
            if (used[i]!=COUNT) abort();
            for (int j=0;j<COUNT;j++) printf("%llu%c",samples[i][j],j==COUNT-1?'\n':' ');
        }
        fflush(stdout);
    }
}
