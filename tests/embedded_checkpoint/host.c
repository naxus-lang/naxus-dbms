#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
typedef unsigned long long U;
static U done,open_ns,start;
static int fault;
static int value(const char *key) {
    const char *v=getenv(key);
    return v ? atoi(v) : 0;
}
U setting_value(U i) { return value(i==0 ? "KV_COUNT" : i==1 ? "KV_WIDE" : "KV_FAIL"); }
void timer(U step) {
    const char *stop=getenv("KV_STOP");
    if (step>=2 && stop && !strcmp(stop,"head-events")) {
        int count=0;
        for (int i=3;i<256;i++) {
            int flags=fcntl(i,F_GETFD);
            if (flags<0) continue;
            if (!(flags&FD_CLOEXEC)) abort();
            ++count;
        }
        printf("fds=%d\n",count);
    }
    U t=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    if (!(step%2)) start=t;
    else if (step==1) open_ns=t-start;
    else printf("ns %llu %llu\n",open_ns,t-start);
}
static int target(const char *point) {
    const char *wanted=getenv("KV_STOP");
    return wanted && !strcmp(point,wanted) && done>=(U)value("KV_AFTER");
}
int host_half(void) { return target("wal-half"); }
int host_interrupt(void) { int f=fault; fault=0; return f; }
void host_stop(const char *point) {
    const char *stop=getenv("KV_STOP");
    if (stop && !strcmp(stop,"head-events") &&
        (!strcmp(point,"kv-head-open") || !strcmp(point,"kv-head-reuse")))
        printf("%s\n",point);
    if ((!stop || !*stop) && value("KV_FAIL")>=2 && done>=(U)value("KV_AFTER") &&
        (!strcmp(point,"ready") || !strcmp(point,"kv-written"))) fault=1;
    if (!target(point)) return;
    printf("%s %llu\n",point,done);
    fflush(stdout);
    if (getchar()=='K') return;
    abort();
}
void accepted(void) { ++done; host_stop("accepted"); }
