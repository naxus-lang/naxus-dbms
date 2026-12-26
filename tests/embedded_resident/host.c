// Linked only by the stop-enabled independent test application.
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

typedef unsigned long long U;
static U loads, reuses, hits;
int host_half(void) { return 0; }
void host_stop(const char *point) {
    if (!strcmp(point,"resident-load")) loads++;
    if (!strcmp(point,"resident-reuse")) reuses++;
    if (!strcmp(point,"resident-hit")) hits++;
}
U observe(U phase) {
    int descriptors=0;
    for (int i=3;i<256;i++) {
        int flags=fcntl(i,F_GETFD);
        if (flags<0) continue;
        if (!(flags&FD_CLOEXEC)) return 1;
        descriptors++;
    }
    printf("%llu %llu %llu %llu %d\n",phase,loads,reuses,hits,descriptors);
    fflush(stdout);
    return getchar()!='K';
}
