// Per-statement storage. Leave room within 16 MiB for the bounded syntax
// lists (at most MAX_SQL tokens), symbol table, source slots and scratch.
enum { QUERY_BYTES=16*1024*1024, QUERY_RESERVE=3*1024*1024, QUERY_ROWS=65536,
       QUERY_GROUPS=16384, SOURCE_SLOTS=2048 };
typedef struct {
    unsigned id,alias,pk,count,layout;
    Field def[];
} Source;
static Source *sources[SOURCE_SLOTS];
static unsigned char *arena;
static size_t arena_used, retained_bytes, held;
static size_t diagnosis;
static Json *plan;

// The low end holds bound sources followed by the current block's temporary
// rows/groups. IN members survive a block and grow down from the high end.
static void *workspace_bytes(size_t bytes,int retained) {
    size_t limit=QUERY_BYTES-QUERY_RESERVE;
    if (bytes>limit) return NULL;
    bytes=(bytes+7)&~(size_t)7;
    if (bytes>limit-arena_used-retained_bytes) return NULL;
    if (!arena) arena=calloc(1,limit);
    if (!arena) return NULL;
    if (retained) {
        retained_bytes+=bytes;
        return arena+limit-retained_bytes;
    }
    void *p=arena+arena_used;
    arena_used+=bytes;
    return p;
}
static void *allocate_query(size_t bytes) { return workspace_bytes(bytes,0); }
static void close_query(void) {
    free(arena);
    arena=NULL;
    arena_used=held=retained_bytes=0;
    memset(sources,0,sizeof sources);
    json_object_put(plan);
    plan=NULL;
}
void sql_bound(void) { diagnosis=SIZE_MAX; }
uint64_t sql_at(uint64_t at) { diagnosis=at; return 0; }
uint64_t sql_keep_source(uint64_t s,uint64_t alias) {
    if (s>=SOURCE_SLOTS) return LIMIT;
    Source *sdef=allocate_query(sizeof *sdef+field_count*sizeof(Field));
    if (!sdef) return LIMIT;
    *sdef=(Source){table_id,alias,primary,field_count,layout};
    memcpy(sdef->def,fields,field_count*sizeof(Field));
    sources[s]=sdef;
#ifdef NX_FAULTS
    // Interleave a writer between two bindings in a single read statement.
    const char *gate=getenv("NX_SQL_READ_GATE");
    if (gate && !s) {
        int fd=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);
        if (fd<0 || close(fd)) return INTERNAL;
        for (int i=0;!access(gate,F_OK);++i) {
            if (i>=1000) return CANCELLED;
            usleep(10000);
        }
    }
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
uint64_t sql_poll_query(void) {
    if (expired()) return TX_TIMEOUT;
    struct pollfd watch={channel,POLLIN,0};
    if (poll(&watch,1,0)>0) {
        char c;
        if ((watch.revents&(POLLHUP|POLLERR)) || !recv(channel,&c,1,MSG_PEEK|MSG_DONTWAIT))
            return CANCELLED;
    }
    return 0;
}
uint64_t sql_force_scan(void) {
#ifdef NX_FAULTS
    return getenv("NX_SQL_FULL_SCAN")!=NULL;
#else
    return 0;
#endif
}
