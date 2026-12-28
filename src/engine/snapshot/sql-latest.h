// One bounded, volatile snapshot per listener. Clients never receive this
// memory. Only a fresh read-only SQL engine can import the published spans.
#include <sys/mman.h>
enum { SQL_SPANS=256 };
static struct {
    atomic_ullong available;
    SqlRoot root;
    unsigned char footer[FOOT];
    Span spans[SQL_SPANS];
    unsigned char bytes[CHUNK];
} *latest;

void sql_latest_open(void) {
    void *memory=mmap(NULL,sizeof *latest,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANON,-1,0);
    if (memory==MAP_FAILED) return;
    latest=memory;
    atomic_init(&latest->available,0);
    if (!atomic_is_lock_free(&latest->available)) {
        munmap(latest,sizeof *latest);
        latest=NULL;
    }
}

static int reserve_sql_slot(int held) {
    if (!latest || active->length>CHUNK || active->ranges>SQL_SPANS) return 0;
    if (held) return 1;
    // A stale writer may still have this FD open after another session
    // recovered its WAL. Fall back to full publication in that case.
    if (!flock(active->fd,LOCK_EX|LOCK_NB)) return 1;
    if (errno!=EWOULDBLOCK) exit(7);
    return 0;
}

// With wal.d exclusively locked, only this writer's preceding publication
// can supply a prefix. A checkpoint worker always passes previous=0.
static U sql_retained(const Generation *g,const SqlRoot *root,U previous) {
    const SqlRoot *old=&latest->root;
    if (!previous || g!=active || atomic_load(&latest->available)!=previous ||
        old->seq!=previous || root->seq!=previous+1 || old->token!=root->token ||
        old->index!=root->index || old->bytes!=group_start || group_start>root->bytes ||
        old->record.st_dev!=root->record.st_dev || old->record.st_ino!=root->record.st_ino ||
        old->logs.st_dev!=root->logs.st_dev || old->logs.st_ino!=root->logs.st_ino ||
        sql_overwrites_used>SQL_OVERWRITES) return 0;
    return group_start;
}

static void copy_sql_arena(const Generation *g,U retained) {
    if (retained) {
        for (unsigned i=0;i<sql_overwrites_used;i++) {
            U at=sql_overwrites[i].offset;
            U length=sql_overwrites[i].length;
            // Do not dirty unchanged large runs in the shared mapping.
            // Small edits are cheaper to copy unconditionally.
            if (length>=4096 && !memcmp(latest->bytes+at,g->bytes+at,length)) continue;
            memcpy(latest->bytes+at,g->bytes+at,length);
        }
    }
    memcpy(latest->bytes+retained,g->bytes+retained,g->length-retained);
#ifdef NX_FAULTS
    if (memcmp(latest->bytes,g->bytes,g->length)) exit(7);
    if (retained) boundary("sql-slot-unpublished");
#endif
}

static int share_sql_root(Generation *g,U previous) {
    SqlRoot root={.token=token,.seq=g->cut,.size=g->limit,.bytes=g->length,
                  .count=g->ranges,.index=(int)(g-generations)};
    int logs=sql_writer_pending(&root,g->fd,g==frozen);
    if ((U)root.record.st_size!=g->log_bytes || (U)root.nodes.st_size>g->limit) exit(7);
    if (flock(logs,LOCK_EX|LOCK_NB)) {
        if (errno==EWOULDBLOCK) return 0;
        exit(7);
    }
    U retained=sql_retained(g,&root,previous);
    // The arena appends spans in order. Only the last old span can
    // grow. The same predecessor and lock checks as the bytes apply.
    U old_count=latest->root.count;
    U keep=retained && old_count && old_count<=g->ranges ? old_count-1 : 0;
    atomic_store(&latest->available,0);
    latest->root=root;
    memcpy(latest->footer,footer_bytes,FOOT);
    memcpy(latest->spans+keep,g->spans+keep,(g->ranges-keep)*sizeof(Span));
#ifdef NX_FAULTS
    if (memcmp(latest->spans,g->spans,g->ranges*sizeof(Span))) exit(7);
#endif
    copy_sql_arena(g,retained);
    atomic_store(&latest->available,g->cut);
    if (flock(logs,LOCK_UN)) exit(7);
    return 1;
}

static int read_latest_sql(void) {
    if (!latest || !atomic_load(&latest->available)) return 0;
    int logs=sql_latest_lock(dir);
    if (logs<0) return 0;
    SqlRoot *r=&latest->root;
    if (!r->seq || atomic_load(&latest->available)!=r->seq ||
        (store=sql_latest_pin(dir,logs,r))<0) {
        close(logs);
        return 0;
    }
    // Copy only changed spans. An interrupted writer may be recovered and
    // its trailing bytes trimmed after we drop the slot lock. The base
    // remains protected by our shared node lock throughout the statement.
    active=generations;
    generations[0].fd=generations[1].fd=-1;
    active->bytes=malloc(r->bytes);
    active->spans=malloc(r->count*sizeof(Span));
    if (!active->bytes || !active->spans) exit(7);
    memcpy(active->bytes,latest->bytes,r->bytes);
    memcpy(active->spans,latest->spans,r->count*sizeof(Span));
    memcpy(footer_bytes,latest->footer,FOOT);
    active->ranges=r->count;
    active->length=r->bytes;
    committed=size=r->size;
    token=r->token;
    seq=r->seq;
    if (close(logs)) exit(7);
    recycling=wal_enabled=1;
    configure_pages();
    parallel_points=0;
    if (setvbuf(stdout,(char *)output,_IOFBF,CHUNK)) exit(7);
    sql_storage_ready(token,seq);
    return 1;
}
