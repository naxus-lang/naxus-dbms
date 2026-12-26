// Instrument only the independent consumer, never the engine.
#include <fcntl.h>
#include <libproc.h>
#include <malloc/malloc.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef unsigned long long U;
static void handler(int sig) { (void)sig; }
static struct stat saved[4];
static int fds,threads;
static size_t baseline;
static int interrupt;
int host_interrupt(void) { int was=interrupt; interrupt=0; return was; }
U host_probe(U phase) {
    if (phase==7) return rename("a/wal.d/a","a/wal.d/held")!=0;
    if (phase==8) return rename("a/wal.d/held","a/wal.d/a")!=0;
    if (phase==6) {
#ifdef NX_EMBEDDED_TEST
        interrupt=1;
#endif
        return interrupt;
    }
    if (phase==2) {
        int fd=open("a/tree.nxb",O_RDWR);
        if (fd<0) return 1;
        unsigned char byte=0;
        int ok=pread(fd,&byte,1,28)==1;
        byte^=1;
        return !ok || pwrite(fd,&byte,1,28)!=1 || close(fd);
    }
    if (phase==3) {
        int fd=open("a",O_RDONLY|O_DIRECTORY);
        if (fd<0) return 1;
        int locked=flock(fd,LOCK_EX|LOCK_NB);
        close(fd);
        return locked==0;
    }
    if (!phase) signal(SIGPIPE,handler);
    struct sigaction sa;
    if (sigaction(SIGPIPE,NULL,&sa) || sa.sa_handler!=handler) return 2;
    for (int i=0;i<4;i++) {
        struct stat st;
        if (i==3 ? stat(".",&st) : fstat(i,&st)) return 3;
        if (!phase) saved[i]=st;
        if (saved[i].st_dev!=st.st_dev || saved[i].st_ino!=st.st_ino) return 4;
    }
    struct proc_fdinfo table[1024];
    struct proc_taskinfo task;
    int n=proc_pidinfo(getpid(),PROC_PIDLISTFDS,0,table,sizeof table);
    if (n<=0 || !proc_pidinfo(getpid(),PROC_PIDTASKINFO,0,&task,sizeof task)) return 5;
    if (!phase) { fds=n; threads=task.pti_threadnum; }
    if (n!=fds || threads!=task.pti_threadnum) return 6;
    malloc_statistics_t info;
    malloc_zone_statistics(NULL,&info);
    if (phase==4) baseline=info.size_in_use;
    if (phase==5) {
        printf("fds=%d threads=%d heap_delta=%lld\n",n/(int)sizeof table[0],threads,
               (long long)info.size_in_use-(long long)baseline);
        if (info.size_in_use>baseline+65536) return 7;
        if (getchar()!='K') return 8;
    }
    return 0;
}
