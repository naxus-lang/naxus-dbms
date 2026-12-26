// (index ID, NULL flag, ordered INTEGER, primary key). The PK suffix
// makes non-unique entries distinct. A same-value UPDATE emits no delta.
typedef struct { unsigned char b[14]; } IndexKey;
static IndexKey additions[sizeof changes/24], removals[sizeof changes/24];
static size_t added,removed;

static IndexKey entry(unsigned id, Field f, unsigned pk) {
    IndexKey k={{0x30}};
    encode(k.b+1,4,id);
    k.b[5]=!!f.null;
    encode(k.b+6,4,f.null ? 0 : f.biased);
    encode(k.b+10,4,pk);
    return k;
}
uint64_t sql_delta(uint64_t i, uint64_t op) {
    Object *o=objects+i;
    int p=field_position(o->col);
    if (p<0) return INTERNAL;
    unsigned pk=fields[primary].biased;
    IndexKey before=entry(o->idx,previous[p],pk),after=entry(o->idx,fields[p],pk);
    if (op==7 && !memcmp(&before,&after,sizeof after)) return 0;
    if (added+removed+(op==7 ? 2 : 1)>sizeof changes/24) return LIMIT;
    if (op!=6) removals[removed++]=before;
    if (op!=8) additions[added++]=after;
    return 0;
}
static int stage_keys(IndexKey *keys,size_t n,int op) {
    batch=0;
    for (size_t i=0;i<n;++i) {
        int e=stage(op,keys[i].b,14,NULL,0);
        if (e) return e;
    }
    return 0;
}
uint64_t sql_flush_indexes(void) {
    int err=stage_keys(removals,removed,8);
    if (!err) err=stage_keys(additions,added,6);
    return err;
}

static int index_range(unsigned id,int match,Word x) {
    IndexKey lo=entry(id,(Field){.biased=x},0),hi=lo;
    if (match) memset(hi.b+10,255,4);
    else memset(hi.b+5,255,9);
    return range(lo.b,14,hi.b,14);
}
static int valid_entry(unsigned id) {
    return key_size==14 && key[0]==0x30 && number(key+1,4)==id && key[5]<=1 &&
           (!key[5] || !number(key+6,4)) && !value_size;
}
uint64_t sql_clear_index(uint64_t i) {
    unsigned id=objects[i].idx;
    if (index_range(id,0,0)) return INTERNAL;
    if (batch && changes[batch]!=8) batch=0;
    int found;
    while ((found=next_pair())==1) {
        if (expired()) return TX_TIMEOUT;
        if (!valid_entry(id)) return INTERNAL;
        int err=stage(8,key,14,NULL,0);
        if (err) return err;
    }
    return found<0 ? INTERNAL : 0;
}
uint64_t sql_index_range(uint64_t i) {
    return index_range(objects[i].idx,0,0);
}
uint64_t sql_index_value(uint64_t i) {
    if (expired()) return NO_DEFAULT+2;
    int found=next_pair();
    if (!found) return NO_DEFAULT;
    if (found<0 || !valid_entry(objects[i].idx)) return NO_DEFAULT+1;
    return key[5] ? SQL_NULL : number(key+6,4);
}

// Drain a range before starting a second one on the same pinned view.
// v4 uses the response size as a loose bound. v5 also counts live
// materialized left rows and retained IN values, independently of output.
static unsigned *pks;
static size_t pk_count,pk_cap,pk_at;
static int push_pk(unsigned pk) {
    if (pk_count==pk_cap) {
        size_t n=pk_cap ? pk_cap*2 : 256;
        if (n>SIZE_MAX/sizeof *pks) return LIMIT;
        unsigned *keys=realloc(pks,n*sizeof *keys);
        if (!keys) return LIMIT;
        pks=keys;
        pk_cap=n;
    }
    pks[pk_count++]=pk;
    return 0;
}
static unsigned used_index;
uint64_t sql_index_seek(uint64_t i, uint64_t x) {
    used_index=objects[i].idx;
    if (index_range(used_index,1,x)) return INTERNAL;
    size_t max_keys=protocol>=5 ? QUERY_ROWS-held : MAX_FRAME;
    pk_count=pk_at=0;
    int found;
    while ((found=next_pair())==1) {
        if (expired()) return TX_TIMEOUT;
        if (protocol>=5 && !(pk_count%256)) {
            int status=sql_poll_query();
            if (status) return status;
        }
        if (!valid_entry(used_index) || key[5] || number(key+6,4)!=x) return INTERNAL;
        if (pk_count==max_keys || push_pk(number(key+10,4))) return LIMIT;
    }
    return found<0 ? INTERNAL : 0;
}
uint64_t sql_index_row(void) {
    if (pk_at==pk_count) return 0;
    unsigned pk=pks[pk_at++];
    if (sql_range(pk,pk)) return INTERNAL;
    int status=sql_row();
    if (status!=1) return status ? status : INTERNAL;
    return next_pair()==0 ? 1 : INTERNAL;
}

uint64_t sql_foreign_range(uint64_t i) {
    Object *o=objects+i;
    unsigned char lo[9],hi[9];
    table_id=o->target;
    row_key(lo,0);
    row_key(hi,UINT32_MAX);
    if (range(lo,9,hi,9)) return INTERNAL;
    int found;
    pk_count=0;
    while ((found=next_pair())==1) {
        if (expired()) return TX_TIMEOUT;
        if (key_size!=9 || memcmp(key,lo,5)) return INTERNAL;
        if (push_pk(number(key+5,4))) return LIMIT;
    }
    name_count=0;
    if (found<0 || open_id(o->owner)) return INTERNAL;
    return sql_range(0,UINT32_MAX);
}
uint64_t sql_parent_exists(uint64_t x) {
    size_t a=0,b=pk_count;
    while (a<b) {
        size_t m=a+(b-a)/2;
        if (pks[m]<x) a=m+1;
        else b=m;
    }
    return a<pk_count && pks[a]==x;
}
