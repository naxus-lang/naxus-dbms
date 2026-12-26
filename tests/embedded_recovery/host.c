#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int target(const char *name) {
    const char *point=getenv("KV_STOP");
    return point && !strcmp(name,point);
}
int host_half(void) { return target("wal-half"); }
void host_stop(const char *name) {
    if (!target(name)) return;
    puts(name);
    fflush(stdout);
    (void)getchar();
    abort();
}
unsigned long long scenario(void) { return atoi(getenv("KV_SCENARIO")); }
void acknowledged(void) { host_stop("acknowledged"); }
