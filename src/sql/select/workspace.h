// Row materialization and key storage only. The Naxus executor decides
// which rows match, what to aggregate and which results are visible.
enum { BUCKETS=32768 };
typedef struct { uint64_t matched, values[]; } SavedRow;
typedef struct Group { struct Group *next; uint64_t data[]; } Group;
typedef struct Member { struct Member *next; int64_t num; uint64_t den,q; } Member;
static SavedRow **saved;
static Group **group_list, **buckets, *current_group;
static Member **members;
static uint64_t cells[256], group_key[128];
static size_t nkeys,nacc,ngroups,nsaved;
static unsigned marked[256],positions[256],needed;
static size_t subrows, temporary_start;
static unsigned char has_null[SOURCE_SLOTS];
static void reset_buffers(void) {
    subrows=temporary_start=0;
    members=NULL;
    memset(has_null,0,sizeof has_null);
}
uint64_t sql_setup(uint64_t keys,uint64_t aggregates,uint64_t join) {
    if (!temporary_start) temporary_start=arena_used+1;
    size_t mark=temporary_start-1;
    if (arena_used>mark) memset(arena+mark,0,arena_used-mark);
    arena_used=mark;
    nkeys=keys;
    nacc=aggregates;
    needed=ngroups=nsaved=0;
    memset(marked,0,sizeof marked);
    held=subrows;
    if (join) {
        saved=allocate_query(QUERY_ROWS*sizeof *saved);
        if (!saved) return LIMIT;
    }
    group_list=NULL;
    return 0;
}
void sql_need(uint64_t slot) {
    if (!marked[slot]) positions[needed++]=slot;
    marked[slot]=1;
}
void sql_capture(uint64_t side,uint64_t blank) {
    for (unsigned i=0;i<needed;++i) {
        unsigned k=positions[i];
        if (k/128==side) cells[k]=blank ? SQL_NULL : sql_read(k%128);
    }
}
uint64_t sql_cell(uint64_t k) { return cells[k]; }
uint64_t sql_save_left(void) {
    if (held==QUERY_ROWS) return LIMIT;
    unsigned n=0;
    for (unsigned i=0;i<needed;++i) if (positions[i]<128) ++n;
    SavedRow *r=allocate_query(sizeof *r+n*sizeof(uint64_t));
    if (!r) return LIMIT;
    n=0;
    for (unsigned i=0;i<needed;++i) {
        unsigned k=positions[i];
        if (k<128) r->values[n++]=cells[k];
    }
    saved[nsaved++]=r;
    ++held;
    return 0;
}
uint64_t sql_left(uint64_t index) {
    SavedRow *r=saved[index];
    unsigned n=0;
    for (unsigned i=0;i<needed;++i) {
        unsigned k=positions[i];
        if (k<128) cells[k]=r->values[n++];
    }
    return r->matched;
}
void sql_match(uint64_t index) { saved[index]->matched=1; }
static size_t bucket_key(const uint64_t *v,size_t n) {
    uint64_t h=0;
    for (size_t i=0;i<n;++i) {
        h=(h^v[i])*11400714819323198485ULL;
        h^=h>>31;
    }
    return h%BUCKETS;
}
void sql_key(uint64_t i,uint64_t slot) { group_key[i]=cells[slot]; }
uint64_t sql_bucket(void) {
    if (!group_list) {
        group_list=allocate_query(QUERY_GROUPS*sizeof *group_list);
        buckets=allocate_query(BUCKETS*sizeof *buckets);
        if (!group_list || !buckets) return LIMIT;
    }
    size_t b=bucket_key(group_key,nkeys);
    Group *g=buckets[b];
    while (g && memcmp(g->data,group_key,nkeys*8)) g=g->next;
    if (!g) {
        if (ngroups==QUERY_GROUPS) return LIMIT;
        g=allocate_query(sizeof *g+(nkeys+2*nacc)*8);
        if (!g) return LIMIT;
        g->next=buckets[b];
        memcpy(g->data,group_key,nkeys*8);
        buckets[b]=g;
        group_list[ngroups++]=g;
#ifdef NX_FAULTS
        // Exercise checked transitions without creating billions of rows.
        const char *seed=getenv("NX_SQL_AGG_SEED");
        if (seed && nacc) {
            g->data[nkeys]=!strcmp(seed,"count") ? INT64_MAX : 1;
            g->data[nkeys+1]=!strcmp(seed,"min") ? (uint64_t)INT64_MIN : INT64_MAX;
        }
#endif
    }
    current_group=g;
    return 0;
}
uint64_t sql_groups(void) { return ngroups; }
void sql_group(uint64_t i) { current_group=group_list[i]; }
void sql_restore_key(uint64_t i,uint64_t slot) { cells[slot]=current_group->data[i]; }
uint64_t sql_acc(uint64_t i) { return current_group->data[nkeys+i]; }
void sql_put_acc(uint64_t i,uint64_t x) { current_group->data[nkeys+i]=x; }

// Canonical fractions avoid floating conversion for IN and HAVING.
static uint64_t magnitude(int64_t x) { return x<0 ? 0-(uint64_t)x : (uint64_t)x; }
uint64_t sql_compare(uint64_t a,uint64_t b,uint64_t c,uint64_t d) {
    __int128 x=(__int128)(int64_t)a*d, y=(__int128)(int64_t)c*b;
    return x<y ? 0 : x==y ? 1 : 2;
}
uint64_t sql_member(uint64_t q,uint64_t x,uint64_t den,uint64_t insert) {
    if (!den) {
        if (insert) has_null[q]=1;
        return has_null[q];
    }
    int64_t num=(int64_t)x;
    uint64_t a=magnitude(num), b=den;
    while (b) { uint64_t r=a%b; a=b; b=r; }
    num/= (int64_t)a;
    den/=a;
    uint64_t parts[]={q,num,den};
    size_t k=bucket_key(parts,3);
    if (!members) {
        if (!insert) return 0;
        members=workspace_bytes(BUCKETS*sizeof *members,1);
        if (!members) return LIMIT;
    }
    for (Member *m=members[k];m;m=m->next)
        if (m->q==q && m->num==num && m->den==den) return 1;
    if (insert) {
        if (held==QUERY_ROWS) return LIMIT;
        Member *m=workspace_bytes(sizeof *m,1);
        if (!m) return LIMIT;
        *m=(Member){members[k],num,den,q};
        members[k]=m;
        ++subrows;
        ++held;
    }
    return 0;
}
