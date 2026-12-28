// A temporary branch forks only a clean, published SQL generation. Do not
// enter bk_wal_open() on the source: even opening a view may repair its WAL.
#include <sys/statvfs.h>

_Static_assert(sizeof(((BranchBase *)0)->footer)==FOOT, "branch root size");

static int empty_logs(void) {
    int d=open("wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (d<0) return 0;
    struct stat st;
    int ok=1;
    for (int i=0; i<2; ++i) {
        if (fstatat(d,i ? "b" : "a",&st,AT_SYMLINK_NOFOLLOW) ||
            !S_ISREG(st.st_mode) || st.st_nlink!=1 || st.st_size) ok=0;
    }
    close(d);
    return ok;
}

// Only the read helper calls this, initially and once after unpinning.
// Keep only the shared nodes lock after pinning.
// Open a distinct directory description; the listener shares its own fd.
int bk_branch_pin(int source, U expected, BranchBase *base) {
    if (fchdir(source)) return 7;
    // A live writer owns its checkpoint. Give it a bounded opportunity
    // to finish without holding a lock or ever recovering the source.
    // A stale hint cannot authorize a dirty branch: check both logs below.
    if (latest && atomic_load(&latest->available)) {
        U until=nanos()+20000000;
        while (atomic_load(&latest->available) && nanos()<until) {
            struct timespec pause={0,250000};
            nanosleep(&pause,NULL);
        }
    }
    int d=open(".",O_RDONLY|O_DIRECTORY);
    if (d<0) return 7;
    if (flock(d,LOCK_SH|LOCK_NB)) {
        int status=errno==EWOULDBLOCK ? 9 : 7;
        close(d);
        return status;
    }
    if (!empty_logs()) { close(d); return 10; }
    managed_wal=1;
    durable_seq=0;
    recycling=0;
#ifdef NX_FAULTS
    watch_pin=base;
#endif
    int err=snapshot(0);
#ifdef NX_FAULTS
    watch_pin=NULL;
#endif
    // Once pinned, later commits can only append. The file may already
    // have grown after dropping the directory lock, so check EOF here.
    struct stat st;
    if (err) { close(d); return err; }
    int invalid=fstat(store,&st) || st.st_nlink!=1;
    if (close(d) || invalid) return 2;
    if (!recycling || article_index || token!=expected || !size ||
        unpack(footer_bytes+4,4)!=3 ||
        unpack(footer_bytes+48,4)!=crc32(0,footer_bytes,48)) return 2;
    if ((U)st.st_size!=size) return 10;
    base->token=token;
    base->seq=durable_seq;
    base->limit=size;
    memcpy(base->footer,footer_bytes,FOOT);
    return 0;
}

void bk_branch_unpin(void) {
    if (store>=0) close(store);
    store=-1;
}

static int (*wait_guard_io)(int,int);
static int pipe_bytes(int fd, void *buf, size_t n, int send) {
    unsigned char *p=buf;
    while (n) {
        ssize_t k=send ? write(fd,p,n) : read(fd,p,n);
        if (k<0 && errno==EINTR) continue;
        if (k<0 && wait_guard_io && (errno==EAGAIN || errno==EWOULDBLOCK) &&
            wait_guard_io(fd,send)) continue;
        if (k<=0) return 0;
        p+=k;
        n-=k;
    }
    return 1;
}

U bk_branch_initial(void) { return PREFIX; }

// Check both volumes. Available blocks are a pressure signal, not a reservation.
int bk_branch_space(int fd, U extra) {
    struct statvfs space;
    if (fstatvfs(fd,&space) || !space.f_frsize) return 7;
    U need=BRANCH_BYTES+extra;
#ifdef NX_FAULTS
    if (getenv("NX_PREVIEW_LOW_SPACE") && extra && branch_peer>=0) return 6;
    if (getenv("NX_PREVIEW_NO_SPACE")) return 6;
#endif
    return space.f_bavail>=need/space.f_frsize+(need%space.f_frsize!=0) ? 0 : 6;
}

int bk_branch_pressure(const BranchBase *base, int scratch, U growth) {
    struct stat st;
    if (fstat(store,&st) || (U)st.st_size<base->limit) return 7;
    if ((U)st.st_size-base->limit>growth) return 6;
    int err=bk_branch_space(store,0);
    return err || scratch==store ? err : bk_branch_space(scratch,0);
}

// One engine at a time may use this private socket. Requests have no
// filename or write payload. Control messages ping or retire the lease.
int bk_branch_read(int peer, const BranchBase *base, U growth, int (*wait_io)(int,int)) {
    wait_guard_io=wait_io;
    U request[2];
    unsigned char buf[65536];
    if (!pipe_bytes(peer,request,sizeof request,0)) return 0;
    U pos=request[0], n=request[1];
    if (pos>base->limit || n>base->limit-pos || n>CHUNK) return 0;
    if (!n && pos==1) return 2;
    if (!n) {
        int err=bk_branch_pressure(base,store,growth);
        if (err && wait_io) return -err;
        unsigned char ok=!err;
        return pipe_bytes(peer,&ok,1,1);
    }
    while (n) {
        size_t part=n>sizeof buf ? sizeof buf : (size_t)n;
        ssize_t r=pread(store,buf,part,pos);
        if (r<0 && errno==EINTR) continue;
        if (r<=0 || !pipe_bytes(peer,buf,r,1)) return 0;
        pos+=r;
        n-=r;
    }
    return 1;
}

int bk_branch_alive(void) {
    if (branch_peer<0) return 1;
    U ping[2]={0,0};
    unsigned char ok;
    return pipe_bytes(branch_peer,ping,sizeof ping,1) &&
           pipe_bytes(branch_peer,&ok,1,0) && ok==1;
}

// Only the SQL coordinator may retire the lease after reaping its engine.
int bk_branch_done(BranchEnd *end) {
    U done[2]={1,0};
    return pipe_bytes(branch_peer,done,sizeof done,1) &&
           pipe_bytes(branch_peer,end,sizeof *end,0) && end->retired==1;
}

static void branch_fetch(unsigned char *out, U pos, U n) {
    U req[2]={pos,n};
    if (!n || n>CHUNK || !pipe_bytes(branch_peer,req,sizeof req,1) ||
        !pipe_bytes(branch_peer,out,n,0)) _exit(7);
}

// The SQL session calls this after leaving the source directory. Each engine
// child reopens the published branch head, never the parent's current head.
int bk_branch_start(int peer, const BranchBase *base, U child, U budget) {
    if (peer<0 || !base->limit || !child || child==base->token || !budget) return 0;
    branch_peer=peer;
    branch_limit=base->limit;
    branch_budget=budget;
    branch_token=child;
    if (!bk_branch_alive()) return 0;
    token=child;
    data_name();
    int fd=open(nodes,O_CREAT|O_EXCL|O_WRONLY|O_NOFOLLOW,0600);
    if (fd<0 || close(fd)) return 0;
    // No parent holes are eligible. Only retain the root, with its existing
    // logical offsets. The private generation counter starts at zero.
    memcpy(footer_bytes,base->footer,FOOT);
    size=branch_limit;
    int head=open("tree.nxb",O_CREAT|O_EXCL|O_WRONLY|O_NOFOLLOW,0600);
    if (head<0 || save_extents(head) || close(head)) return 0;
    if (mkdir("wal.d",0700)) return 0;
    for (int i=0; i<2; ++i) {
        int log=open(i ? "wal.d/b" : "wal.d/a",O_CREAT|O_EXCL|O_WRONLY|O_NOFOLLOW,0600);
        if (log<0 || close(log)) return 0;
    }
    return 1;
}
