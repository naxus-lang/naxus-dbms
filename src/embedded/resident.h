// A handle owns the last committed root, which may be ahead of tree.nxb.
// execution serializes binding it to the shared tree's scratch variables.
typedef struct {
    Tag tags[3][WAYS];
    unsigned char bytes[WAYS*(2048+4096+NODE)];
    U age;
} IndexCache;

typedef struct {
    unsigned char *data;
    U capacity;
} Arena;

typedef struct ValueCache ValueCache;

typedef struct Replacement Replacement;
typedef struct {
    U operations, input_bytes, crc;
    U size, free_bytes, length, ranges, span_capacity;
    unsigned char footer[FOOT];
    struct extent *map;
    size_t count, capacity, original, cursor;
    Span *spans;
    Slot *slots;
    unsigned bins[BINS], used_slots, slot_capacity;
    Replacement *replacements;
} Preview;

struct Resident {
    Transient *image;
    int live, data, logs[2], head_fd;
    struct stat head, nodes, wal, log[2];
    KVHead layout;
    U token, seq, size, free_bytes;
    unsigned char footer[FOOT];
    struct extent *map, *spare;
    size_t count, capacity, spare_capacity;
    size_t original, cursor;
    int pinned, turn;
    Generation saved[2];
    struct { U span, offset, phase; } cut;
    Arena arena[2];
    Preview preview;
    IndexCache *index;
    ValueCache *values;
};

#include "value-cache.h"
static int detach(void *);
#include "preview.h"

// Only mounted persistent handles own this FD. Zero is a valid FD.
static int release_head(Resident *r) {
    int h=r->head_fd;
    r->head_fd=-1;
    return h>=0 && close(h) ? 7 : 0;
}

static int resident_drop(Resident *r) {
    int error=0;
    if (r->live && !r->image) {
        if (release_head(r)) error=7;
        if (close(r->data)) error=7;
        for (int i=0;i<2;i++) if (close(r->logs[i])) error=7;
    }
    r->live=0;
    discard_preview(&r->preview);
    for (int i=0;i<2;i++) {
        free(r->saved[i].manifest);
        free(r->saved[i].spans);
        r->saved[i]=(Generation){0};
    }
    memset(&r->cut,0,sizeof r->cut);
    if (r->values) free(r->values->data);
    free(r->values);
    r->values=NULL;
    free(r->index);
    r->index=NULL;
    free(r->map);
    r->map=NULL;
    r->count=r->capacity=0;
    free(r->spare);
    r->spare=NULL;
    r->spare_capacity=0;
    return error;
}

static int resident_close(Resident *r,int root) {
    int error=resident_drop(r);
    if (r->image ? transient_free(r->image) : close(root)) error=7;
    for (int i=0;i<2;i++) free(r->arena[i].data);
    free(r);
    return error;
}

// Grow only on a staged write. A redo can use both generations, while
// an ordinary get needs neither of the standalone writer's large arenas.
static void resident_reserve(U need) {
    Arena *a=&call.db->arena[active-generations];
    if (need>a->capacity) {
        U n=4096;
        while (n<need) n*=2;
        if (n>arena_limit) n=arena_limit;
        unsigned char *data=realloc(a->data,n);
        if (!data) fail(7);
        a->data=data;
        a->capacity=n;
    }
    active->bytes=a->data;
}

static int unchanged(const struct stat *a,const char *name) {
    struct stat b;
    return !fstatat(call.root,name,&b,AT_SYMLINK_NOFOLLOW) &&
           b.st_dev==a->st_dev && b.st_ino==a->st_ino &&
           b.st_size==a->st_size && b.st_nlink==a->st_nlink &&
           b.st_mode==a->st_mode && b.st_uid==a->st_uid &&
           b.st_mtimespec.tv_sec==a->st_mtimespec.tv_sec &&
           b.st_mtimespec.tv_nsec==a->st_mtimespec.tv_nsec &&
           b.st_ctimespec.tv_sec==a->st_ctimespec.tv_sec &&
           b.st_ctimespec.tv_nsec==a->st_ctimespec.tv_nsec;
}

// Borrow only for a mounted checkpoint, never for cold recovery. Recheck
// both the retained descriptor and its path after the request's initial
// validation. On failure the checkpoint drops the whole mount, including h.
static int resident_head(void) {
    Resident *r=call.db;
    KV_STOP("kv-head-check");
    if (!unchanged(&r->head,"tree.nxb")) fail(7);
    if (r->head_fd<0) {
        r->head_fd=forget(open_kv_head());
        KV_STOP("kv-head-open");
    } else {
        struct stat st;
        if (fstat(r->head_fd,&st) || !matches_kv_head(&st)) fail(7);
        KV_STOP("kv-head-reuse");
    }
    return r->head_fd;
}

static int current_files(Resident *r) {
    return unchanged(&r->head,"tree.nxb") && unchanged(&r->nodes,nodes) &&
           unchanged(&r->wal,"wal.d") && unchanged(&r->log[0],"wal.d/a") &&
           unchanged(&r->log[1],"wal.d/b");
}

// Cold mount finishes replay and publication before accepting requests.
static int record_files(Resident *r) {
    return !fstatat(call.root,"tree.nxb",&r->head,AT_SYMLINK_NOFOLLOW) &&
           S_ISREG(r->head.st_mode) && r->head.st_nlink==1 &&
           (!kv_head.stride || matches_kv_head(&r->head)) &&
           !fstat(store,&r->nodes) && (U)r->nodes.st_size==size &&
           !fstatat(call.root,"wal.d",&r->wal,AT_SYMLINK_NOFOLLOW) &&
           S_ISDIR(r->wal.st_mode) &&
           !fstat(generations[0].fd,&r->log[0]) && !r->log[0].st_size &&
           !fstat(generations[1].fd,&r->log[1]) && !r->log[1].st_size;
}

// Outside a guarded FFI call we cannot use allocation(), which can jump.
static int detach(void *ptr) {
    if (!ptr) return 1;
    for (int i=0;i<32;i++) if (call.objects[i]==ptr) {
        call.objects[i]=NULL;
        return 1;
    }
    return 0;
}

// Retirements after original become reusable only in the next generation.
static int save_map(Resident *r) {
    if (!detach(holes)) return 7;
    r->original=r->image ? count : original;
    r->cursor=r->image ? 0 : cursor;
    r->spare=r->map;
    r->spare_capacity=r->capacity;
    r->map=holes;
    r->count=count;
    r->capacity=capacity;
    r->free_bytes=free_bytes;
    holes=NULL;
    count=capacity=original=cursor=free_bytes=0;
    return 0;
}

static int resident_save(Resident *r) {
    if (!r->image) {
        int i=(int)(active-generations);
        if (call.admitted) {
            if (fstat(active->fd,&r->log[i]) ||
                (U)r->log[i].st_size!=active->log_bytes || !detach(active->spans)) return 7;
            free(r->saved[i].spans);
            r->saved[i]=*active;
        } else {
            if (!record_files(r)) return 7;
            r->layout=kv_head;
            r->pinned=pinned;
            r->turn=i;
            r->saved[i].base=seq;
        }
    }
    if (save_map(r)) return 7;
    r->size=size;
    r->token=token;
    r->seq=seq;
    memcpy(r->footer,footer_bytes,FOOT);
    invalidate_values(r);
    if (r->index) memset(r->index->tags,0,sizeof r->index->tags);
    return 0;
}

static void copy_map(Resident *r) {
    if (r->spare) {
        *allocation(NULL)=holes=r->spare;
        capacity=r->spare_capacity;
        r->spare=NULL;
        r->spare_capacity=0;
    }
    if (capacity<r->count) {
        holes=resize(holes,r->count*sizeof *holes);
        if (!holes) fail(7);
        capacity=r->count;
    }
    if (r->count) memcpy(holes,r->map,r->count*sizeof *holes);
    count=r->count;
    original=r->original;
    cursor=r->cursor;
    free_bytes=r->free_bytes;
}

#include "checkpoint.h"

// Bind a scratch map only for a write or a read with pending changes.
// Read-only requests can use the resident root without walking the map.
static void resident_work(Resident *r) {
    if ((call.tx && call.tx->count) || call.operation>=6) {
        if (call.tx) {
            call.preview=!call.commit;
            if (r->preview.operations) {
                resume_preview(&r->preview);
                return;
            }
        }
        copy_map(r);
        // reserve_span may extend the last run. Copy descriptors only.
        if (active->ranges) {
            Span *copy=resize(NULL,active->ranges*sizeof *copy);
            if (!copy) fail(7);
            memcpy(copy,active->spans,active->ranges*sizeof *copy);
            active->capacity=active->ranges;
            active->spans=copy;
        }
    } else if (call.operation==4 && !r->image) {
        // Never let a preview populate the committed index cache.
        if (!r->index) r->index=calloc(1,sizeof *r->index);
        if (!r->index) return; // cache is optional
        unsigned char *p=r->index->bytes;
        for (int i=0;i<3;i++) {
            U width=2048ULL<<i;
            pools[i]=(Pool){1,width,r->index->tags[i],p};
            p+=WAYS*width;
        }
        age=r->index->age;
    }
}

static void resident_loaded(void) {
    Resident *r=call.db;
    if (resident_save(r)) fail(7);
    // Recovery spans belong to this call. The new epoch starts empty.
    for (int i=0;i<2;i++) {
        generations[i]=(Generation){.fd=generations[i].fd};
    }
    active->base=seq;
    r->head_fd=-1;
    r->data=forget(store);
    for (int i=0;i<2;i++) r->logs[i]=forget(generations[i].fd);
    r->live=1;
    KV_STOP("resident-load");
    resident_work(r);
}

static int resident_resume(void) {
    Resident *r=call.db;
    if (!r->live) return 0;
    if (!r->image) {
        token=r->token;
        data_name();
        if (!current_files(r)) {
#ifdef NX_EMBEDDED_SQL
            // A mounted SQL catalog must never adopt a replacement tree.
            // Only a new open may check its marker and recover that root.
            fail(7);
#else
            if (resident_drop(r)) fail(7);
            return 0; // re-enter the original validation and recovery path
#endif
        }
        KV_STOP("resident-reuse");
        kv_head=r->layout;
        dir=call.root;
        store=r->data;
        pinned=r->pinned;
        for (int i=0;i<2;i++) {
            generations[i]=r->saved[i];
            generations[i].fd=r->logs[i];
            generations[i].bytes=r->arena[i].data;
        }
    }
    recycling=managed_wal=compact_wal=elastic=wal_enabled=1;
    session=TX_APPLY;
    parallel_points=0;
    active=generations+r->turn;
    if (other(active)->manifest) frozen=other(active);
    arena_limit=ARENA+HIGH_WATER-CUT;
    size=committed=r->size;
    token=r->token;
    seq=r->seq;
    durable_seq=frozen ? frozen->base : active->base;
    memcpy(footer_bytes,r->footer,FOOT);
    if (!r->image && (call.operation>=6 || (call.commit && call.tx->count)))
        advance_checkpoint(r,0);
    resident_work(r);
    return 1;
}
