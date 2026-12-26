// One synchronous engine invocation. Every foreign call has its own recovery
// point in C. Never jump across a Naxus frame or from another thread.
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <setjmp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <unistd.h>
#include <zlib.h>
#ifdef __APPLE__
#include <dispatch/dispatch.h>
#include <libproc.h>
#include <sys/clonefile.h>
#endif

typedef unsigned long long Word;
#include "recovery.h"
typedef struct {
    Word id,token,seq,count;
    size_t bytes, capacity;
    unsigned char *data;
    int failed;
} Pending;
typedef struct Transient Transient;
static Word transient_open(void);
static Word transient_prepare(void);
static void transient_fetch(unsigned char *,Word,Word);
enum { VALUE_BLOCK=4096 };
enum { VALUE_DIRECT, VALUE_REUSE, VALUE_RANGE };
static void range_value(unsigned char *,Word,Word);
typedef struct Resident Resident;
static int resident_resume(void);
static int resident_head(void);
static void preview_write(Word,const unsigned char *,Word);
static const unsigned char *preview_read(const unsigned char *,Word *);
static void resident_reserve(Word);
static pthread_mutex_t execution = PTHREAD_MUTEX_INITIALIZER;
#include <stddef.h>
static struct Invocation {
    // Synchronous failures only. The adapter never changes the caller's
    // signal mask or jumps from a signal handler (see the build checks).
    sigjmp_buf guard;
    int root, error, admitted, operation;
    Transient *image;
    Resident *db;
    Word initial_token, last_miss;
    int creating, ready, maintaining;
    Pending *tx;
    int commit, applied, missing, value_mode, preview;
    int files[16];
    void *objects[32];
    FILE *stream;
    unsigned char *response;
    size_t reserved;
    size_t bytes, received;
    unsigned char request[31+256+65536];
} call;

static _Noreturn void fail(int code) {
    call.error = code;
    siglongjmp(call.guard,1);
}

// Include transient allocations and descriptors that don't reach a global
// variable when a checksum, allocation or system call fails.
static void **allocation(void *p) {
    for (size_t i=0;i<32;i++) if (call.objects[i]==p) return call.objects+i;
    fail(7);
}
static void *resize(void *p,size_t n) {
    void **slot=allocation(p);
    void *q=realloc(p,n);
    if (q) *slot=q;
    return q;
}
static void *zeroes(size_t n,size_t width) {
    void **slot=allocation(NULL);
    return *slot=calloc(n,width);
}
static void release(void *p) {
    if (p) { *allocation(p)=NULL; free(p); }
}
static int track(int fd) {
    if (fd<0) return fd;
    for (int i=0;i<16;i++) if (call.files[i]<0) return call.files[i]=fd;
    close(fd);
    fail(7);
}
static int forget(int fd) {
    for (int i=0;i<16;i++) if (call.files[i]==fd) {
        call.files[i]=-1;
        return fd;
    }
    fail(7);
}
static FILE *stream_open(int fd,const char *flags) {
    FILE *f=fdopen(fd,flags);
    if (f) { forget(fd); call.stream=f; }
    return f;
}
static int stream_close(FILE *f) {
    call.stream=NULL;
    return fclose(f);
}
static int scoped_open(int d,const char *name,int flags) {
    if (d==call.root && !strcmp(name,"."))
        return track(fcntl(d,F_DUPFD_CLOEXEC,3));
    int fd=openat(d,name,flags|O_CLOEXEC|O_NOFOLLOW,0600);
    if (fd<0) return -1;
    struct stat st;
    if (fstat(fd,&st) || st.st_uid!=geteuid() || (st.st_mode&077) ||
        ((flags&O_DIRECTORY) ? !S_ISDIR(st.st_mode) :
         (!S_ISREG(st.st_mode) || st.st_nlink!=1))) {
        close(fd);
        errno=EACCES;
        return -1;
    }
    if ((flags&O_CREAT) && (flags&O_EXCL)) {
        int ok=1;
        if (d==call.root && call.initial_token && !strncmp(name,"nodes.",6))
            ok=claim(fd,0,node_tag,call.initial_token);
        if (d!=call.root && (!strcmp(name,"a") || !strcmp(name,"b"))) {
            struct stat parent;
            ok=!fstat(d,&parent) && claim(fd,0,log_tag,parent.st_ino);
        }
        if (!ok) {
            if (same_entry(d,name,fd)) unlinkat(d,name,0);
            close(fd);
            return -1;
        }
    }
    return track(fd);
}
static int temporary(char *name,int directory) {
    strcpy(name,directory ? KV_LOG_STAGE : KV_HEAD_STAGE);
    if (directory && mkdirat(call.root,name,0700)) return -1;
    int f=scoped_open(call.root,name,directory ? O_DIRECTORY|O_RDONLY : O_CREAT|O_EXCL|O_RDWR);
    if (f<0) return -1;
    struct stat st;
    if (fstat(call.root,&st) || !claim(f,directory,stage_tag,st.st_ino)) {
        close(forget(f));
        unlinkat(call.root,name,directory ? AT_REMOVEDIR : 0);
        return -1;
    }
    KV_STOP(directory ? "log-stage" : "head-stage");
    if (directory) return close(forget(f));
    return f;
}
static void embedded_output(const unsigned char *p,Word n) {
    enum { MAX_RESPONSE=1024*1024 };
    if (n>MAX_RESPONSE-call.received) fail(6);
    if (call.received+n>call.reserved) {
        size_t capacity=call.reserved ? call.reserved : 256;
        while (capacity<call.received+n) capacity*=2;
        unsigned char *next=resize(call.response,capacity);
        if (!next) fail(7);
        call.response=next;
        call.reserved=capacity;
    }
    memcpy(call.response+call.received,p,n);
    call.received+=n;
}
static void embedded_admit(void) {
    if (call.tx && !call.commit) fail(2);
    call.admitted=1;
}
static void embedded_synced(void) {
#ifdef NX_EMBEDDED_TEST
    // Failure after admission, before the caller receives an outcome.
    extern int host_interrupt(void);
    if (host_interrupt()) fail(8);
#endif
}
static Word embedded_next(void);
static int quiet(FILE *f,const char *format,...) { (void)f; (void)format; return 0; }
static const char *option(const char *name) {
    return !strcmp(name,"NX_INDEX_MIB") ? "0" : NULL;
}

static int scoped_rename(const char *from,const char *to) {
#ifdef NX_EMBEDDED_TEST
    extern int host_interrupt(void);
    if (call.maintaining && host_interrupt()) { errno=EIO; return -1; }
#endif
    return renameat(call.root,from,call.root,to);
}
