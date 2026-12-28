// Row materialization and key storage only. The Naxus executor decides
// which rows match, what to aggregate and which results are visible.
enum { BUCKETS=32768 };
typedef struct { uint64_t matched, values[]; } SavedRow;
typedef struct Group { struct Group *next; uint64_t data[]; } Group;
typedef struct Member { struct Member *next; int64_t num; uint64_t den,q; } Member;
static SavedRow **saved;
static unsigned char left_positions[128];
static unsigned left_count;
static Group **group_list, **buckets;
// The group's keys immediately precede its accumulator pairs.
static uint64_t *accumulators;
static Member **members;
static uint64_t cells[256], group_key[128];
static size_t nkeys,nacc,ngroups,nsaved;
static unsigned char marked[256];
static unsigned positions[256],needed;
// A direct scan has one source for the entire query block. Remember
// offsets only, never pointers to the cursor's borrowed input.
static struct {
    unsigned char prefix[4+5+16]; // COPY value length, layout and NULL bitmap.
#ifdef NX_SQL
    unsigned char key_prefix[11]; // Field count, key length, row tag and table ID.
    uint16_t copy_offsets[128];
    size_t stride;
    int adjacent_pair, key_first;
    uint32_t low,span;
#endif
    uint16_t offsets[128]; // Zero selects the primary key.
    size_t header_bytes,bytes;
} full_row;
static size_t subrows;
static unsigned char has_null[SOURCE_SLOTS];
static void invalidate_full_row(void) {
    full_row.bytes=0;
#ifdef NX_SQL
    full_row.stride=0;
#endif
}
static void reset_buffers(void) {
    invalidate_full_row();
    accumulators=NULL;
    saved=NULL;
    subrows=0;
    members=NULL;
    memset(has_null,0,sizeof has_null);
}
uint64_t sql_setup(uint64_t keys,uint64_t aggregates,uint64_t join) {
    // Release block-local rows without touching retained IN members.
    arena_used=0;
    nkeys=keys;
    nacc=aggregates;
    invalidate_full_row();
    needed=ngroups=nsaved=0;
    memset(marked,0,sizeof marked);
    held=subrows;
    saved=NULL;
    left_count=0;
    if (join) {
        // Keep the full budget charge. Only [0, nsaved) is readable,
        // and every entry is installed before nsaved advances.
        saved=reserve_workspace(QUERY_ROWS*sizeof *saved,0,0);
        if (!saved) return LIMIT;
    }
    group_list=buckets=NULL;
    accumulators=NULL;
    return 0;
}
void sql_need(uint64_t slot) {
    if (!marked[slot]) {
        invalidate_full_row();
        positions[needed++]=slot;
        if (saved && slot<128) left_positions[left_count++]=(unsigned char)slot;
    }
    marked[slot]=1;
}
void sql_capture(uint64_t side,uint64_t blank) {
    for (unsigned i=0;i<needed;++i) {
        unsigned k=positions[i];
        if (k/128==side) cells[k]=blank ? SQL_NULL : sql_read(k%128);
    }
}
uint64_t sql_cell(uint64_t k) { return cells[k]; }
static int prepare_full_row(void) {
    if (!field_count || field_count>128 || primary>=field_count ||
        needed>field_count || layout>UINT32_MAX) return 0;
    size_t prefix=layout==1 ? 2 : 5;
    size_t at=prefix+(field_count+7)/8;
    unsigned char *header=full_row.prefix+4;
    header[0]=layout==1 ? 1 : 2;
    encode(header+1,prefix-1,layout);
    memset(header+prefix,0,at-prefix);
    for (unsigned i=0;i<needed;++i) {
        unsigned slot=positions[i];
        if (slot>=field_count) return 0;
        full_row.offsets[i]=slot==primary ? 0 : at+4*(slot-(slot>primary));
#ifdef NX_SQL
        full_row.copy_offsets[i]=slot==primary ? 11 : 19+full_row.offsets[i];
#endif
    }
    full_row.header_bytes=at;
    full_row.bytes=at+4*(field_count-1);
#ifdef NX_SQL
    full_row.stride=0;
    // A direct scan never changes range within a query block. As with
    // the column offsets, sql_setup invalidates this on the next block.
    if (protocol==5 && statement==SELECT_K && !memcmp(lower,upper,5)) {
        uint32_t low=(uint32_t)number(lower+5,4);
        uint32_t high=(uint32_t)number(upper+5,4);
        if (low>high) return 1; // Leave an empty range to the checked cursor.
        full_row.low=low;
        full_row.span=high-low;
        encode(full_row.key_prefix,2,2);
        encode(full_row.key_prefix+2,4,9);
        memcpy(full_row.key_prefix+6,lower,5);
        encode(full_row.prefix,4,full_row.bytes);
        full_row.key_first=needed && positions[0]==primary;
        full_row.adjacent_pair=needed==2 &&
            full_row.copy_offsets[1]==full_row.copy_offsets[0]+4;
        full_row.stride=19+full_row.bytes;
    }
#endif
    return 1;
}
#ifdef NX_SQL
// Only borrow an intact, fixed-width COPY row. The primary key is the
// only variable part of the key. Check it before advancing the cursor.
// On any mismatch leave the cursor for the normal decoder and merge.
// Keep this check in the scalar loop even when bounded reads share it.
#if defined(__clang__) || defined(__GNUC__)
__attribute__((always_inline))
#endif
static inline const unsigned char *take_buffered_row(uint32_t *key) {
    if (!full_row.stride || pending>=0 || cursor!=stop ||
        range_at>=range_end || range_end-range_at<full_row.stride) return 0;
    const unsigned char *p=range_input+range_at;
    if (memcmp(p,full_row.key_prefix,11)) return 0;
    if (full_row.span!=UINT32_MAX) {
        uint32_t k=(uint32_t)number(p+11,4);
        // Below low, the unsigned difference exceeds even UINT32_MAX-low.
        if ((uint32_t)(k-full_row.low)>full_row.span) return 0;
        if (key) *key=k;
    }
    size_t h=full_row.header_bytes;
    if (h==3 ? memcmp(p+15,full_row.prefix,7) : memcmp(p+15,full_row.prefix,4+h)) return 0;
    range_at+=full_row.stride;
    return p;
}
static int capture_buffered_row(void) {
    uint32_t key=0;
    const unsigned char *p=take_buffered_row(&key);
    if (!p) return 0;
    if (full_row.adjacent_pair) {
        uint64_t pair=number(p+full_row.copy_offsets[0],8);
        cells[positions[0]]=pair>>32;
        cells[positions[1]]=(uint32_t)pair;
    } else {
        // Reuse the key decoded by the COPY interval check.
        unsigned i=0;
        if (full_row.key_first && full_row.span!=UINT32_MAX) {
            cells[positions[0]]=key;
            i=1;
        }
        for (;i<needed;++i) cells[positions[i]]=number(p+full_row.copy_offsets[i],4);
    }
    return 1;
}
#endif
// Single-source scans only. A row without NULLs has fixed offsets, so
// materialize just the slots requested by the bound expressions. Validate
// the entire bitmap and payload, including columns absent from the query.
static uint64_t scan_after_deadline(void) {
    const unsigned char *k,*v;
    size_t n;
    int found=row_after_deadline(&k,&v,&n);
    if (found!=1) return found;
    if (!full_row.bytes && !prepare_full_row()) return INTERNAL;
    size_t h=full_row.header_bytes;
    if (n!=full_row.bytes || (h==3 ? memcmp(v,full_row.prefix+4,3) : memcmp(v,full_row.prefix+4,h))) {
        if (decode_row(fields,field_count,primary,layout,k,v,n)) return INTERNAL;
        sql_capture(0,0);
        return 1;
    }
    for (unsigned i=0;i<needed;++i) {
        unsigned offset=full_row.offsets[i];
        cells[positions[i]]=number(offset ? v+offset : k+5,4);
    }
    return 1;
}
uint64_t sql_scan_cells(void) {
    if (expired()) return TX_TIMEOUT;
#ifdef NX_SQL
    if (capture_buffered_row()) return 1;
#endif
    return scan_after_deadline();
}
// Keep the existing validation, cursor and deadline order. The complete
// 32-bit biased domain plus NULL is disjoint from EOF and all errors.
uint64_t sql_scan_value(uint64_t column) {
    if (column>=128 || !marked[column]) return SQL_NULL+1+INTERNAL;
#ifdef NX_SQL
    // A primary interval can mark the key as well as the aggregate
    // argument. The single-value caller consumes only the latter.
    if (needed==1 || (needed==2 && primary<128 && marked[primary])) {
        unsigned index=positions[0]==column ? 0 : 1;
        // Regular v5 reads have exactly one cutoff. Leave precedence
        // between simultaneous limits to the common check.
#if defined(__APPLE__)
        if (query_deadline.ticks && !preview_deadline && tx!=ACTIVE) {
            if (tick_limit_reached()) return SQL_NULL+1+TX_TIMEOUT;
        } else
#endif
        if (expired()) return SQL_NULL+1+TX_TIMEOUT;
        const unsigned char *p=take_buffered_row(NULL);
        if (p) {
            uint64_t value=number(p+full_row.copy_offsets[index],4);
            cells[column]=value;
            return value;
        }
        uint64_t status=scan_after_deadline();
        return status==1 ? cells[column] : SQL_NULL+1+status;
    }
#endif
    uint64_t status=sql_scan_cells();
    return status==1 ? cells[column] : SQL_NULL+1+status;
}
uint64_t sql_save_left(void) {
    if (held==QUERY_ROWS) return LIMIT;
#if defined(NX_SQL) && defined(NX_FAULTS)
    if (joining_point() && !nsaved) {
        int err=pause_query("NX_SQL_JOIN_GATE");
        if (err) return err;
    }
#endif
    SavedRow *r=reserve_workspace(sizeof *r+left_count*sizeof(uint64_t),0,0);
    if (!r) return LIMIT;
    r->matched=0;
    for (unsigned i=0;i<left_count;++i) r->values[i]=cells[left_positions[i]];
    saved[nsaved]=r;
    ++nsaved;
    ++held;
    return 0;
}
uint64_t sql_left(uint64_t index) {
    SavedRow *r=saved[index];
    for (unsigned i=0;i<left_count;++i) cells[left_positions[i]]=r->values[i];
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
static Group *allocate_group(void) {
    Group *g=allocate_query(sizeof *g+(nkeys+2*nacc)*sizeof *g->data);
    if (!g) return NULL;
#ifdef NX_FAULTS
    // Exercise checked transitions without creating billions of rows.
    const char *seed=getenv("NX_SQL_AGG_SEED");
    if (seed && nacc) {
        g->data[nkeys]=!strcmp(seed,"count") ? INT64_MAX : 1;
        g->data[nkeys+1]=!strcmp(seed,"min") ? (uint64_t)INT64_MIN : INT64_MAX;
        if (!strcmp(seed,"block-high")) g->data[nkeys+1]=INT64_MAX-(INT64_C(1)<<39);
        if (!strcmp(seed,"block-low")) g->data[nkeys+1]=(uint64_t)(INT64_MIN+(INT64_C(1)<<39));
        if (!strcmp(seed,"block-count")) {
            g->data[nkeys]=INT64_MAX-256;
            g->data[nkeys+1]=0;
        }
    }
#endif
    return g;
}
uint64_t sql_bucket(void) {
    // No key can change the current group. Keep just its accumulator pairs
    // in the statement arena, without allocating either lookup array.
    if (!nkeys) {
        if (ngroups) return 0;
        Group *g=allocate_group();
        if (!g) return LIMIT;
        accumulators=g->data;
        ngroups=1;
        return 0;
    }
    if (!group_list) {
        group_list=allocate_query(QUERY_GROUPS*sizeof *group_list);
        buckets=allocate_query(BUCKETS*sizeof *buckets);
        if (!group_list || !buckets) return LIMIT;
    }
    // Reserve a disjoint direct-address region for one INTEGER key
    // in [-128,127]. NULL and all other keys stay in the hash region.
    uint64_t offset=group_key[0]-(UINT64_C(2147483648)-128);
    int direct=nkeys==1 && offset<256;
    size_t b=direct ? (size_t)offset : bucket_key(group_key,nkeys);
    if (!direct && nkeys==1 && b<256) b+=256;
    Group *g=buckets[b];
    if (!direct)
        while (g && memcmp(g->data,group_key,nkeys*8)) g=g->next;
    if (!g) {
        if (ngroups==QUERY_GROUPS) return LIMIT;
        g=allocate_group();
        if (!g) return LIMIT;
        g->next=buckets[b];
        memcpy(g->data,group_key,nkeys*8);
        buckets[b]=g;
        group_list[ngroups++]=g;
    }
    accumulators=g->data+nkeys;
    return 0;
}
uint64_t sql_groups(void) { return ngroups; }
void sql_group(uint64_t i) { if (nkeys) accumulators=group_list[i]->data+nkeys; }
void sql_restore_key(uint64_t i,uint64_t slot) { cells[slot]=(accumulators-nkeys)[i]; }
uint64_t sql_acc(uint64_t i) { return accumulators[i]; }
void sql_put_acc(uint64_t i,uint64_t x) { accumulators[i]=x; }
void sql_put_pair(uint64_t i,uint64_t count,uint64_t state) {
    accumulators[i]=count;
    accumulators[i+1]=state;
}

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
