// Storage for committed pages. The resident engine owns the root and map.
enum { BLOCK_BYTES=65536 };
struct Transient {
    int fd;
    unsigned char **blocks;
    U allocated, capacity, size;
};

// Only the pre-unlink window has a name. The creator keeps an exclusive
// lock until the last close. Another opener may reap an abandoned slot
// only after obtaining that same lock and rechecking its identity.
static int reclaim_temp(int d,const char *name) {
    struct stat entry;
    if (fstatat(d,name,&entry,AT_SYMLINK_NOFOLLOW) || !S_ISREG(entry.st_mode) ||
        entry.st_uid!=geteuid() || entry.st_nlink!=1 || entry.st_size) return 0;
    int fd=openat(d,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK|O_EXLOCK);
    if (fd<0) return 0;
    Word parent;
    struct stat st,dir;
    int ok=owned(fd,0,temp_tag,&parent) && !fstat(d,&dir) && parent==dir.st_ino &&
           !fstat(fd,&st) && !st.st_size && same_entry(d,name,fd) &&
           !unlinkat(d,name,0);
    close(fd);
    return ok;
}

static int anonymous_file(void) {
    const char *base=getenv("TMPDIR");
    int d=open(base && *base ? base : "/tmp",O_DIRECTORY|O_RDONLY|O_CLOEXEC);
    if (d<0) return -1;
    struct stat dir;
    if (fstat(d,&dir)) { close(d); return -1; }
    enum { SLOTS=32 };
    int fd=-1;
    for (int i=0;i<SLOTS;i++) {
        char name[64];
        snprintf(name,sizeof name,".naxus-kv.%u.%d",(unsigned)geteuid(),i);
        if (fd>=0) {
            // A later slot can outlive an earlier concurrent creator.
            reclaim_temp(d,name);
            continue;
        }
        int flags=O_CREAT|O_EXCL|O_EXLOCK|O_NONBLOCK|O_RDWR|O_CLOEXEC|O_NOFOLLOW;
        fd=openat(d,name,flags,0600);
        if (fd<0 && errno==EEXIST) {
            if (!reclaim_temp(d,name)) continue;
            fd=openat(d,name,flags,0600);
        }
        if (fd<0) {
            if (errno==EEXIST || errno==EWOULDBLOCK || errno==ELOOP) continue;
            break;
        }
        int tagged=claim(fd,0,temp_tag,dir.st_ino);
        KV_STOP("temporary-named");
        struct stat st;
        if (!same_entry(d,name,fd) || unlinkat(d,name,0) || !tagged ||
            fstat(fd,&st) || st.st_nlink) {
            close(fd);
            fd=-1;
            break;
        }
    }
    close(d);
    return fd;
}

static int transient_free(Transient *t) {
    int error=t->fd>=0 && close(t->fd);
    for (U i=0;i<t->allocated;i++) free(t->blocks[i]);
    free(t->blocks);
    free(t);
    return error ? 7 : 0;
}

static U transient_open(void) {
    if (!call.creating) return 7;
    recycling=managed_wal=compact_wal=elastic=wal_enabled=1;
    session=TX_APPLY;
    parallel_points=0;
    active=generations;
    arena_limit=ARENA+HIGH_WATER-CUT;
    token=1;
    return 0;
}

static U transient_prepare(void) {
    if (seq) seal_generation(active);
    call.ready=1;
    return 0;
}

static int grow_memory(Transient *t) {
    U required=(size+BLOCK_BYTES-1)/BLOCK_BYTES;
    if (required>t->capacity) {
        U capacity=t->capacity ? t->capacity : 8;
        while (capacity<required) capacity*=2;
        unsigned char **p=realloc(t->blocks,capacity*sizeof *p);
        if (!p) return 7;
        t->blocks=p;
        t->capacity=capacity;
    }
    while (t->allocated<required) {
        unsigned char *p=calloc(1,BLOCK_BYTES);
        if (!p) return 7;
        t->blocks[t->allocated++]=p;
    }
    return 0;
}

static int transfer_pages(unsigned char *data,U pos,U n,int writing) {
    Transient *t=call.image;
    while (n) {
        U part=n;
        if (t->fd<0) {
            U at=pos%BLOCK_BYTES;
            if (part>BLOCK_BYTES-at) part=BLOCK_BYTES-at;
            unsigned char *p=t->blocks[pos/BLOCK_BYTES]+at;
            if (writing) memcpy(p,data,part);
            else memcpy(data,p,part);
        } else {
            ssize_t done=writing ? pwrite(t->fd,data,n,pos) : pread(t->fd,data,n,pos);
            if (done<0 && errno==EINTR) continue;
            if (done<=0) return 7;
            part=done;
        }
        data+=part;
        pos+=part;
        n-=part;
    }
    return 0;
}

static void transient_fetch(unsigned char *data,U pos,U n) {
    U limit=call.image->size;
    if (pos>limit || n>limit-pos) fail(7);
#ifdef NX_EMBEDDED_TEST
    extern int host_interrupt(void);
    if (host_interrupt()==2) fail(7);
#endif
    if (transfer_pages(data,pos,n,0)) fail(7);
}

// Called outside the FFI recovery point. place() targets only holes in
// the old image or its suffix. Keep the old root on any transfer failure.
static int transient_publish(void) {
    Transient *t=call.image;
    if (t->fd<0 && grow_memory(t)) return 7;
    for (U i=0;i<active->ranges;i++) {
        Span s=active->spans[i];
        if (transfer_pages(active->bytes+s.offset,s.pos,s.length,1)) return 7;
#ifdef NX_EMBEDDED_TEST
        extern int host_interrupt(void);
        if (host_interrupt()==1) return 7;
#endif
    }
    t->size=size;
    return 0;
}
