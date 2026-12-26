#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
typedef unsigned long long U;
static U staged,replaced,resumed,synced;
int host_half(void) { return 0; }
void host_stop(const char *point) {
    if (!strcmp(point,"tx-staged")) ++staged;
    if (!strcmp(point,"preview-resume")) ++resumed;
    if (!strcmp(point,"preview-replace")) ++replaced;
    if (!strcmp(point,"wal-sync")) ++synced;
}
U probe(U step) {
    if (!step) return atoi(getenv("KV_MODE"));
    if (step==1) {
        // Change metadata only. The committed root still has the same
        // token and sequence but its arena must be mounted again.
        struct timespec times[2]={{0,UTIME_OMIT},{1,0}};
        return utimensat(AT_FDCWD,"store/tree.nxb",times,0)!=0;
    }
    if (step==2) {
        printf("%llu %llu %llu %llu\n",staged,resumed,replaced,synced);
        fflush(stdout);
        if (getenv("KV_WAIT")) return getchar()!='K';
    }
    staged=replaced=resumed=synced=0;
    return 0;
}
