// All drivers link to this same object within an OS, like the DBMS FFI.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/falloc.h>
#endif

typedef uint64_t U;
enum { COUNT=160, GROUP=10, CAP=530069, SPACE=8*1024*1024 };
static struct sample { U reset,write,sync,total; } samples[COUNT], *sample;
static unsigned char data[CAP];
static int fd,split,reserve;
static U size,offset,start,prev;

static void fail(const char *s) { perror(s); exit(2); }
static U now(void) {
#ifdef __APPLE__
    return clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
#else
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC,&ts)) fail("clock");
    return (U)ts.tv_sec*1000000000+ts.tv_nsec;
#endif
}

U probe_begin(void) {
    size = strtoull(getenv("NBYTES"),NULL,10);
    reserve = atoi(getenv("RESERVE"));
    split = atoi(getenv("SPLIT"));
    if (size && size!=18069 && size!=CAP) exit(2);
    for (U i=0;i<CAP;i++) data[i]=(unsigned char)(i*17+53);
    fd = open("trial",O_RDWR|O_CREAT|O_EXCL,0600);
    if (fd<0) fail("create");
    prev=now();
    return COUNT;
}

void probe_start(U i) {
    if (i>=COUNT) exit(2);
    sample = samples+i;
    if (size && i%GROUP==0) {
        U t=now();
        offset=0;
        if (ftruncate(fd,0) || fsync(fd)) fail("reset");
        if (reserve) {
#ifdef __APPLE__
            fstore_t p={.fst_flags=F_ALLOCATEALL,.fst_posmode=F_PEOFPOSMODE,.fst_length=SPACE};
            if (fcntl(fd,F_PREALLOCATE,&p)<0 || p.fst_bytesalloc<SPACE) fail("reserve");
#else
            if (fallocate(fd,FALLOC_FL_KEEP_SIZE,0,SPACE)) {
                if (errno==EOPNOTSUPP || errno==ENOSYS) exit(77);
                fail("reserve");
            }
#endif
            struct stat st;
            if (fstat(fd,&st) || st.st_size) fail("EOF");
        }
        sample->reset=now()-t;
    }
    data[0]=(unsigned char)i;
    start=now();
}

static void put(U from,U end) {
    while (from<end) {
        ssize_t k=pwrite(fd,data+from,end-from,offset+from);
        if (k<0 && errno==EINTR) continue;
        if (k<=0) fail("write");
        from+=k;
    }
}
void probe_write(void) {
    if (size) {
        if (split) { put(0,48); put(48,size); }
        else put(0,size);
        offset+=size;
    }
    sample->write=now()-start;
}

void probe_sync(void) {
    U t=now();
    if (size && fsync(fd)) fail("sync");
    U done=now();
    sample->sync=done-t;
    sample->total=done-prev;
    prev=done;
}

void probe_finish(void) {
    if (close(fd)) fail("close");
    for (int i=0;i<COUNT;i++) {
        struct sample x=samples[i];
        printf("%d,%llu,%llu,%llu,%llu\n",i,(unsigned long long)x.reset,
               (unsigned long long)x.write,(unsigned long long)x.sync,(unsigned long long)x.total);
    }
    if (fflush(stdout)) fail("flush");
}
