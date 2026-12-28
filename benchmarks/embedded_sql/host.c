// Identical consumer-side clock and key stream for both release applications.
// No server instrumentation or output inside a sample.
#include <libproc.h>
#include <malloc/malloc.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef unsigned long long U;
enum { OPS=17, MAX_SAMPLES=4096 };
static U times[OPS][MAX_SAMPLES], used[OPS], start, rows, samples, mode, timed;
U bench_init(void) {
    rows=atoi(getenv("SQL_ROWS"));
    mode=atoi(getenv("SQL_MODE"));
    samples=atoi(getenv("SQL_COUNT"));
    timed=atoi(getenv("SQL_TIMED"));
    if (rows<16 || mode>3 || !samples || samples>MAX_SAMPLES) abort();
    return mode;
}
U bench_rows(void) { return rows; }
U bench_count(void) { return samples; }
U bench_timed(void) { return timed; }

U bench_key(U op,U i,U j) {
    if (op==1) return rows+i;
    if (op==3) return i*73%(rows-15)+15*j;
    if (op==7 || op==8) return rows+i;
    return (i*73+j)%rows;
}

void bench_start(void) {
    if (timed) start=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
}
void bench_finish(U op) {
    if (!timed) return;
    U elapsed=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)-start;
    if (op>=OPS || used[op]>=samples || !elapsed) abort();
    times[op][used[op]++]=elapsed;
}

static void usage(pid_t pid) {
    struct rusage_info_v4 info={0};
    if (proc_pid_rusage(pid,RUSAGE_INFO_V4,(rusage_info_t *)&info)) abort();
    printf(" %llu %llu %llu",(U)info.ri_resident_size,(U)info.ri_phys_footprint,
           (U)info.ri_diskio_byteswritten);
}

// The separate resource run retains no result batches. Stop outside SQL while
// the parent measures the mounted directory, including all WAL and old pages.
void bench_point(U point,U backend) {
    if (timed) return;
    struct rusage peak;
    if (getrusage(RUSAGE_SELF,&peak)) abort();
    malloc_statistics_t heap;
    malloc_zone_statistics(NULL,&heap);
    U bytes=0, allocated=0;
    if (mode==1) {
        for (int fd=3;fd<256;fd++) {
            struct stat st;
            if (!fstat(fd,&st) && !st.st_nlink && S_ISREG(st.st_mode)) {
                bytes+=st.st_size;
                allocated+=st.st_blocks*512;
            }
        }
    }
    printf("@ %llu %ld %zu %llu %llu",point,peak.ru_maxrss,heap.size_in_use,bytes,allocated);
    usage(getpid());
    if (backend) usage((pid_t)backend);
    puts("");
    fflush(stdout);
    if (getchar()!='K') abort();
}

#ifdef NX_QUICK_POSTGRES
void bench_report_selected(const char *selected) {
#else
void bench_report(void) {
#endif
    if (!timed) return;
    for (int op=0;op<OPS;op++) {
#ifdef NX_QUICK_POSTGRES
        if (selected[op]=='0') {
            if (used[op]) abort();
            continue;
        }
#endif
        if (used[op]!=samples) abort();
        printf("# %d",op);
        for (U i=0;i<samples;i++) printf(" %llu",times[op][i]);
        puts("");
    }
    fflush(stdout);
}
