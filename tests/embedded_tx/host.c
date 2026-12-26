#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef unsigned long long U;
static int interrupt;
int host_interrupt(void) {
    int armed=interrupt;
    interrupt=0;
    if (armed && !strcmp(getenv("KV_CASE"),"kill_log")) {
        puts("5");
        fflush(stdout);
        (void)getchar();
    }
    return armed;
}

U tx_probe(U phase) {
    if (!phase) {
        const char *mode=getenv("KV_CASE");
        if (!mode) return 0;
        if (!strcmp(mode,"busy")) return 1;
        if (!strcmp(mode,"recover")) return 2;
        if (!strcmp(mode,"after_cancel")) return 3;
        if (!strcmp(mode,"fault") || !strcmp(mode,"kill_log")) return 4;
        if (!strcmp(mode,"stale") || !strcmp(mode,"seq")) return 5;
        if (!strcmp(mode,"io")) return 6;
        if (!strcmp(mode,"read_io")) return 7;
        return 0;
    }
    if (phase==3) { interrupt=1; return 0; }
    printf("%llu\n",phase);
    fflush(stdout);
    return getchar()!='K';
}
