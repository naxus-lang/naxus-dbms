// Private socketpair per snapshot or commit. Only the engine child changes
// directory and owns the legacy stdin/stdout, globals and exit paths.
#include <dirent.h>
#include <limits.h>
#include "../../engine/snapshot/branch-api.h"
static int isolated;

typedef unsigned long long Word;
enum { LIMIT=3, INTERNAL=6, CONFLICT=7, BUSY=8, UNKNOWN=9, DUP_KEY=10,
       NO_TABLE=11, EXISTS=12, BAD_COLUMN=13, DUP_COLUMN=14, NOT_NULL=15,
       DENIED=16, BAD_DEFINITION=17, ARITY=18, CANCELLED=19,
       NO_TX=20, NESTED=21, ABORTED=22, TX_TIMEOUT=23 };
static int link_fd=-1, data_fd=-1, root_fd=-1, creating;
static pid_t engine;
static Word db_token, base_seq;
static int format=2;
enum { META_SIZE=25 };
static int migration_fd=-1;
static int load_migration(void);
static unsigned char version[16];
static unsigned char changes[131072];
static size_t used_change;
static unsigned operations;
static const unsigned char header[19]="PGCOPY\n\377\r\n";

static Word number(const unsigned char *p, size_t n) {
    Word x=0;
    while (n--) x=x*256+*p++;
    return x;
}
static void encode(unsigned char *p, size_t n, Word x) {
    while (n) { p[--n]=(unsigned char)x; x>>=8; }
}

static void stop_at(const char *point) {
#ifdef NX_FAULTS
    const char *stop=getenv("NX_BULK_KILL");
    if (stop && !strcmp(stop,point)) _exit(99);
#else
    (void)point;
#endif
}

static int owned(int fd, int directory) {
    struct stat s;
    return fd>=0 && !fstat(fd,&s) && s.st_uid==geteuid() && !(s.st_mode&077)
        && (directory ? S_ISDIR(s.st_mode) : (S_ISREG(s.st_mode) && s.st_nlink==1));
}

static int read_file(int dir, const char *name, void *out, size_t n, int exact) {
    int f=openat(dir,name,O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
    char extra;
    int ok=owned(f,0) && transfer(f,out,n,0) && (!exact || read(f,&extra,1)==0);
    if (f>=0) close(f);
    return ok;
}

static int check_head(void) {
    unsigned char h[12];
    if (!read_file(data_fd,"tree.nxb",h,sizeof h,0) ||
        (memcmp(h,isolated ? "NXB2" : "NXH2",4) && memcmp(h,isolated ? "NXB3" : "NXH3",4))) return 0;
    if (creating) db_token=number(h+4,8);
    if (db_token!=number(h+4,8)) return 0;
    char name[32];
    snprintf(name,sizeof name,"nodes.%016llx",db_token);
    if (!read_file(data_fd,name,NULL,0,0)) return 0;
    int logs=openat(data_fd,"wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (logs<0) return creating && errno==ENOENT;
    int ok=owned(logs,1) && read_file(logs,"a",NULL,0,0) && read_file(logs,"b",NULL,0,0);
    close(logs);
    return ok;
}

static int database(const char *dir, int init) {
    creating=init;
    if (init && mkdir(dir,0700) && errno!=EEXIST) return 0;
    root_fd=open(dir,O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (!owned(root_fd,1) || fchdir(root_fd)) return 0;
    if (flock(root_fd,LOCK_EX|LOCK_NB)) return errno==EWOULDBLOCK ? -1 : 0;
    if (init) {
        DIR *list=opendir(".");
        if (!list) return 0;
        struct dirent *entry;
        errno=0;
        while ((entry=readdir(list))) {
            if (strcmp(entry->d_name,".") && strcmp(entry->d_name,"..")) break;
        }
        int empty=!entry && !errno;
        closedir(list);
        if (!empty || mkdir("data",0700)) return 0;
    } else {
        unsigned char marker[16];
        if (!read_file(root_fd,"SQL_FORMAT",marker,sizeof marker,1)) return 0;
        if (!memcmp(marker,"NXSQL001",8)) format=1;
        else if (memcmp(marker,"NXSQL002",8)) return 0;
        db_token=number(marker+8,8);
    }
    data_fd=open("data",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    return owned(data_fd,1) && (init || check_head());
}

uint64_t sql_publish(void) {
    unsigned char marker[16]="NXSQL002";
    encode(marker+8,8,db_token);
    if (fsync(data_fd) || fsync(root_fd)) return 1;
    stop_at("init-data");
    int f=open(".initializing",O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW,0600);
    if (f<0 || !transfer(f,marker,sizeof marker,1) || fsync(f) || close(f)) return 1;
    stop_at("init-marker");
    if (rename(".initializing","SQL_FORMAT") || fsync(root_fd)) return 1;
    int parent=open("..",O_RDONLY|O_DIRECTORY);
    return parent<0 || fsync(parent) || close(parent);
}

// These events are independent of stderr diagnostics. A WAL write is never
// attempted until the parent can observe the admission byte.
void sql_storage_ready(Word token, Word seq) {
    unsigned char h[16];
    encode(h,8,token);
    encode(h+8,8,seq);
    if (!transfer(1,h,sizeof h,1)) _exit(7);
}
void sql_before_log(void) {
    if (isolated && !bk_branch_alive()) _exit(20);
    char byte;
    ssize_t n;
    do n=recv(channel,&byte,1,MSG_PEEK|MSG_DONTWAIT); while (n<0 && errno==EINTR);
    if (!n || (n<0 && errno!=EAGAIN && errno!=EWOULDBLOCK)) _exit(20);
    if (expired()) _exit(21);
    if (progress) atomic_fetch_or(&progress->counts,WAL_ADMITTED);
    byte='W';
    if (!transfer(1,&byte,1,1)) _exit(7);
}
void sql_committed(Word token, Word seq) { sql_storage_ready(token,seq); }

// The same low-level status can describe invalid input during replay or a
// rejected mutation. Interpret operation errors only after successful replay.
static int applying;
static int reap(void) {
    if (link_fd<0) return 0;
    close(link_fd);
    link_fd=-1;
    int status;
    pid_t done;
    do done=waitpid(engine,&status,0); while (done<0 && errno==EINTR);
    if (done!=engine || !WIFEXITED(status)) return INTERNAL;
    switch (WEXITSTATUS(status)) {
        case 0: return 0;
        case 5: return applying ? DUP_KEY : INTERNAL;
        case 6: return applying ? LIMIT : INTERNAL;
        case 9: return BUSY;
        case 10: return applying ? CONFLICT : INTERNAL;
        case 11: return INTERNAL; // A staged key disappeared, never an SQL zero-row match.
        case 20: return CANCELLED;
        case 21: return TX_TIMEOUT;
        default: return INTERNAL;
    }
}
uint64_t sql_release(void) { return reap(); }
void sql_child_exit(uint64_t code) { _exit((int)code); }

static size_t tuple(unsigned char *p, const void *key, size_t k, const void *value, size_t v);
static void clear_changes(void);
static int admit(void); // Check the full success response before sending the group.
static int commit_group(void) {
    unsigned char prefix[20], event, after[16];
    memcpy(prefix,version,16);
    encode(prefix+16,4,used_change);
    encode(changes,4,operations);
    if (!transfer(link_fd,prefix,sizeof prefix,1) ||
        !transfer(link_fd,changes,used_change,1)) {
        reap();
        return INTERNAL;
    }
    if (shutdown(link_fd,SHUT_WR)) { reap(); return UNKNOWN; }
    ssize_t received;
    do received=read(link_fd,&event,1); while (received<0 && errno==EINTR);
    if (received<0) { reap(); return UNKNOWN; }
    if (!received) {
        int error=reap();
        return error ? error : INTERNAL;
    }
    int complete=event=='W' && transfer(link_fd,after,sizeof after,0);
    if (reap() || !complete || number(after,8)!=db_token ||
        number(after+8,8)!=base_seq+1) return UNKNOWN;
    return 1;
}

static int preview_changes(void);

// Return 0 only inside the child, 1 on parent success, otherwise a SQL error.
uint64_t sql_launch(uint64_t mode) {
    if (mode==4 && tx==ACTIVE) return link_fd>=0 ? 1 : INTERNAL;
    if (isolated && mode==6) {
        int error=preview_changes();
        if (error) return error;
    }
    if (reap()) return INTERNAL;
    applying=0;
    if (mode==6) {
#ifdef NX_FAULTS
        // Release each writer independently after binding the same generation.
        if (getenv("NX_SQL_BARRIER")) {
            char path[64];
            snprintf(path,sizeof path,".writer.%d",getpid());
            int f=open(path,O_WRONLY|O_CREAT|O_EXCL,0600);
            if (f<0 || close(f)) return INTERNAL;
            for (int i=0;!access(path,F_OK);++i) {
                if (i>=1000) return CANCELLED;
                usleep(10000);
            }
        }
#endif
        if (!operations || operations>64 || base_seq==ULLONG_MAX || !admit()) return LIMIT;
    }
    if (isolated && (mode==1 || !bk_branch_alive())) return CANCELLED;
    if (mode!=1 && !check_head()) return INTERNAL;
    int pair[2];
    if (socketpair(AF_UNIX,SOCK_STREAM,0,pair)) return INTERNAL;
    engine=fork();
    if (!engine) {
        close(pair[0]);
        if (fchdir(data_fd) || dup2(pair[1],0)<0 || dup2(pair[1],1)<0) _exit(7);
        if (pair[1]>1) close(pair[1]);
        if (!freopen("/dev/null","w",stderr)) _exit(7);
        return 0;
    }
    close(pair[1]);
    if (engine<0) { close(pair[0]); return INTERNAL; }
    link_fd=pair[0];
    if (mode==1) {
        if (migration_fd>=0) return load_migration();
        unsigned char initial[32+META_SIZE], k=0x10, meta[META_SIZE]={2};
        size_t size=tuple(initial,&k,1,meta,sizeof meta);
        int ok=transfer(link_fd,initial,size,1);
        if (reap() || !ok) return INTERNAL;
        return 1;
    }
    unsigned char ready[16];
    if (!transfer(link_fd,ready,sizeof ready,0)) {
        int error=reap();
        return error ? error : INTERNAL;
    }
    if (number(ready,8)!=db_token) { reap(); return INTERNAL; }
    if (mode==6) {
        if (memcmp(ready,version,sizeof version)) { reap(); return CONFLICT; }
        applying=1;
        return commit_group();
    }
    has_snapshot=1;
    memcpy(version,ready,sizeof ready);
    base_seq=number(ready+8,8);
    clear_changes();
    return 1;
}

static size_t tuple(unsigned char *p, const void *key, size_t k, const void *value, size_t v) {
    memcpy(p,header,19);
    encode(p+19,2,2);
    encode(p+21,4,k);
    memcpy(p+25,key,k);
    encode(p+25+k,4,v);
    memcpy(p+29+k,value,v);
    encode(p+29+k+v,2,65535);
    return 31+k+v;
}
#include "../transaction/changes.h"

static int base_range(const unsigned char *lo, size_t l, const unsigned char *hi, size_t h) {
    unsigned char buf[5+31+512], reply[19];
    if (!l || l>256 || !h || h>256) return INTERNAL;
#ifdef NX_FAULTS
    // Observe the actual bytes sent to the pinned engine, before the stream
    // is merged with private edits. No executor/plan metadata is consulted.
    const char *trace=getenv("NX_SQL_TRACE");
    if (trace && (lo[0]==0x20 || lo[0]==0x30)) {
        FILE *log=fopen(trace,"a");
        if (!log) return INTERNAL;
        for (size_t i=0;i<l;++i) fprintf(log,"%02x",lo[i]);
        fputc(' ',log);
        for (size_t i=0;i<h;++i) fprintf(log,"%02x",hi[i]);
        fputc('\n',log);
        if (fclose(log)) return INTERNAL;
    }
#endif
    size_t n=tuple(buf+5,lo,l,hi,h);
    buf[0]=4;
    encode(buf+1,4,n);
    if (!transfer(link_fd,buf,n+5,1) || !transfer(link_fd,reply,19,0) ||
        memcmp(reply,header,19)) return INTERNAL;
    return 0;
}

static unsigned char base_key[256], base_value[65536];
static size_t base_key_size, base_value_size;
static int base_next(void) {
    unsigned char h[4];
    if (!transfer(link_fd,h,2,0)) return -1;
    if (number(h,2)==65535) return 0;
    if (number(h,2)!=2 || !transfer(link_fd,h,4,0)) return -1;
    base_key_size=number(h,4);
    if (!base_key_size || base_key_size>sizeof base_key || !transfer(link_fd,base_key,base_key_size,0) ||
        !transfer(link_fd,h,4,0)) return -1;
    base_value_size=number(h,4);
    if (base_value_size>sizeof base_value || !transfer(link_fd,base_value,base_value_size,0)) return -1;
    return 1;
}
#include "../transaction/view.h"

static int lookup(const unsigned char *k, size_t n, int absent) {
    if (range(k,n,k,n)) return INTERNAL;
    int found=next_pair();
    if (!found) return absent;
    if (found<0 || key_size!=n || memcmp(k,key,n) || next_pair()!=0) return INTERNAL;
    return 0;
}
