// Per-statement storage. Leave room within 16 MiB for the bounded syntax
// lists (at most MAX_SQL tokens), symbol table, source slots and scratch.
enum { QUERY_BYTES=16*1024*1024, QUERY_RESERVE=3*1024*1024, QUERY_ROWS=65536,
       QUERY_GROUPS=16384, SOURCE_SLOTS=2048 };
typedef struct {
    unsigned id,alias,pk,count,layout;
    Field def[];
} Source;
static Source *sources[SOURCE_SLOTS];
static size_t source_end, source_bytes;
static unsigned char *arena;
static size_t arena_used, retained_bytes, held;
static size_t diagnosis;
static Json *plan;

// Only materialized rows/groups and retained IN members need the arena.
// Bindings are fixed before execution and share the same statement budget.
static void *reserve_workspace(size_t bytes,int retained,int clear) {
    size_t limit=QUERY_BYTES-QUERY_RESERVE-source_bytes;
    if (bytes>limit) return NULL;
    bytes=(bytes+7)&~(size_t)7;
    if (bytes>limit-arena_used-retained_bytes) return NULL;
    // Keep pointers stable, but initialize only the slices we hand out.
    // A new query block can reuse a dirty prefix below retained IN members.
    if (!arena) arena=malloc(limit);
    if (!arena) return NULL;
    unsigned char *p;
    if (retained) {
        retained_bytes+=bytes;
        p=arena+limit-retained_bytes;
    } else {
        p=arena+arena_used;
        arena_used+=bytes;
    }
    return clear ? memset(p,0,bytes) : p;
}
static void *workspace_bytes(size_t bytes,int retained) {
    return reserve_workspace(bytes,retained,1);
}
static void *allocate_query(size_t bytes) { return workspace_bytes(bytes,0); }
static void close_query(void) {
    free(arena);
    arena=NULL;
    arena_used=held=retained_bytes=0;
    for (size_t i=0;i<source_end;++i) {
        free(sources[i]);
        sources[i]=NULL;
    }
    source_end=source_bytes=0;
    json_object_put(plan);
    plan=NULL;
}
void sql_bound(void) { diagnosis=SIZE_MAX; }
uint64_t sql_at(uint64_t at) { diagnosis=at; return 0; }
#ifdef NX_FAULTS
static int pause_query(const char *name) {
    const char *gate=getenv(name);
    if (gate) {
        int fd=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);
        if (fd<0 || close(fd)) return INTERNAL;
        for (int i=0;!access(gate,F_OK);++i) {
            if (i>=1000) return CANCELLED;
            usleep(10000);
        }
    }
    return 0;
}
#endif
uint64_t sql_keep_source(uint64_t s,uint64_t alias) {
    if (s>=SOURCE_SLOTS) return LIMIT;
    if (arena || sources[s]) return INTERNAL;
    size_t bytes=(sizeof(Source)+field_count*sizeof(Field)+7)&~(size_t)7;
    if (bytes>QUERY_BYTES-QUERY_RESERVE-source_bytes) return LIMIT;
    Source *sdef=malloc(bytes);
    if (!sdef) return LIMIT;
    *sdef=(Source){table_id,alias,primary,field_count,layout};
    memcpy(sdef->def,fields,field_count*sizeof(Field));
    sources[s]=sdef;
    source_bytes+=bytes;
    if (source_end<=s) source_end=s+1;
#ifdef NX_FAULTS
    // Interleave a writer between two bindings in a single read statement.
    if (!s) return pause_query("NX_SQL_READ_GATE");
#endif
    return 0;
}
uint64_t sql_source(uint64_t s,uint64_t attr) {
    Source *r=sources[s];
    if (!r) return 0;
    if (attr==0) return r->count;
    if (attr==1) return r->alias;
    if (attr==2) return r->id;
    if (attr==3) return r->pk;
    return r->def[attr-4].name;
}
uint64_t sql_activate(uint64_t s) {
    Source *r=sources[s];
    table_id=r->id;
    primary=r->pk;
    field_count=r->count;
    layout=r->layout;
    memcpy(fields,r->def,r->count*sizeof(Field));
    return 0;
}
// Only a fixed-width tuple can supply a byte slice before decoding.
// The executor still reads both rows and checks its actual probe key.
uint64_t sql_outer_point(uint64_t key,uint64_t slot) {
#ifdef NX_SQL
    if (key!=SQL_NULL && can_park_after_read() && range_lo_at && !visible &&
        !preview_deadline && role>=1 && request && reader_input>=0 &&
        sources[1] && sources[1]->id && field_count && slot<field_count) {
        for (unsigned i=0;i<field_count;++i)
            if (!fields[i].flags) return sql_range(key,key);
        size_t start=19+(layout==1 ? 2 : 5)+(field_count+7)/8;
        slice_width=start+4*(field_count-1);
        slice_offset=slot==primary ? 11 : start+4*(slot-(slot>primary));
        follow_key[0]=0x20;
        encode(follow_key+1,4,sources[1]->id);
        follow=FOLLOW_OUTER;
    }
#else
    (void)slot;
#endif
    return sql_range(key,key);
}
uint64_t sql_poll_query(void) {
    if (expired()) return TX_TIMEOUT;
    return poll_client();
}
uint64_t sql_force_scan(void) {
#ifdef NX_FAULTS
    return getenv("NX_SQL_FULL_SCAN")!=NULL;
#else
    return 0;
#endif
}
