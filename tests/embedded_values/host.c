// The driver changes the persistent file or arms a temporary read failure
// only while the application has no request in progress.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef unsigned long long U;
static U fills,hits,direct;
static int armed,interrupt;
int host_half(void) { return 0; }
int host_interrupt(void) {
    int code=interrupt;
    interrupt=0;
    return code;
}
void host_stop(const char *point) {
    if (!strcmp(point,"value-direct")) ++direct;
    if (!strcmp(point,"value-hit")) ++hits;
    if (!strcmp(point,"value-fill")) {
        ++fills;
        if (armed) { armed=0; interrupt=2; }
    }
}
U observe(U phase) {
    const char *setting=getenv("KV_MODE");
    if (!setting) abort();
    int mode=atoi(setting);
    if (!phase) return mode;
    printf("%llu %llu %llu %llu\n",phase,fills,hits,direct);
    fflush(stdout);
    if (getchar()!='K') abort();
    fills=hits=direct=0;
    armed=phase==4 && mode==1;
    return 0;
}
