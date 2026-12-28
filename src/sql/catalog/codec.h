// All persisted integers use big endian. ID 0 is reserved, table IDs never wrap.
// v1 has one INTEGER type; flags 0/1/2 denote nullable/required/primary.
typedef struct {
    unsigned name, flags, id, constraint_id;
    Word default_value;
    Word biased;
    int null;
} Field;
static Field fields[128],previous[128];
static unsigned field_count, table_name, primary, projection[128], projected;
static Word table_id, last_id, live, last_column, layout, last_index, last_constraint;
static Word index_count, rule_count;
#define SQL_NULL 4294967296ULL
#define NO_DEFAULT 4294967297ULL

// The high water marks survive DROP. Counts describe live objects only.
static void encode_meta(unsigned char *m) {
    m[0]=format;
    encode(m+1,4,last_id);
    if (format==1) return;
    encode(m+5,4,live);
    encode(m+9,4,last_index);
    encode(m+13,4,index_count);
    encode(m+17,4,last_constraint);
    encode(m+21,4,rule_count);
}
static int save_meta(void) {
    unsigned char k=0x10,m[META_SIZE];
    encode_meta(m);
    return record(7,&k,1,m,format==1 ? 5 : META_SIZE);
}
static size_t result_bytes;

static void column(const char *name, const char *type) {
    Json *c=json_object_new_object();
    put_new(c,"name",str(name));
    put_new(c,"type",str(type));
    add(columns,c);
}

static int store_row(Json *a,Json *r) {
    if (!add(a,r)) return 0;
    json_object_put(r);
    return INTERNAL;
}

static int append_row_to(Json *a,Json *r) {
    result_bytes+=strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN))+1;
    if (result_bytes>MAX_FRAME) { json_object_put(r); return LIMIT; }
    return store_row(a,r);
}
static int append_row(Json *r) { return append_row_to(rows,r); }

static int load_objects(void);
uint64_t sql_meta(void) {
    unsigned char k=0x10;
    if (lookup(&k,1,INTERNAL) || value_size!=(format==1 ? 5 : META_SIZE) ||
        value[0]!=format) return INTERNAL;
    last_id=number(value+1,4);
    live=format==1 ? last_id : number(value+5,4);
    last_index=index_count=last_constraint=rule_count=0;
    if (format==2) {
        last_index=number(value+9,4);
        index_count=number(value+13,4);
        last_constraint=number(value+17,4);
        rule_count=number(value+21,4);
    }
    if (live>last_id || index_count>last_index || rule_count>last_constraint) return INTERNAL;
    return load_objects();
}
uint64_t sql_find(uint64_t name) {
    if (!name || name>name_count) return INTERNAL;
    table_name=name;
    unsigned char k[64]={0x11};
    size_t n=strlen(names[name]);
    memcpy(k+1,names[name],n);
    int err=lookup(k,1+n,NO_TABLE);
    if (err) return err;
    if (value_size!=4) return INTERNAL;
    table_id=number(value,4);
    return !table_id || table_id>last_id ? INTERNAL : 0;
}

static unsigned decode_name(size_t *at) {
    if (*at>=value_size) return 0;
    size_t n=value[(*at)++];
    if (n>value_size-*at) return 0;
    unsigned name=intern(value+*at,n);
    if (!name || memcmp(names[name],value+*at,n)) return 0;
    *at+=n;
    return name;
}
static int decode_schema(void) {
    if (value_size<4 || value[0]!=format) return INTERNAL;
    size_t at=2;
    if (format==1) {
        if (value[1]!=1) return INTERNAL;
        layout=1;
    } else {
        if (value_size<11) return INTERNAL;
        layout=number(value+1,4);
        last_column=number(value+5,4);
        if (!layout) return INTERNAL;
        at=9;
    }
    unsigned name=decode_name(&at);
    if (!name || (table_name && name!=table_name) || at>=value_size) return INTERNAL;
    table_name=name;
    field_count=value[at++];
    if (!field_count || field_count>128) return INTERNAL;
    if (format==1) last_column=field_count;
    unsigned keys=0;
    for (unsigned i=0;i<field_count;++i) {
        Field f={.default_value=NO_DEFAULT};
        if (format==1) {
            if (value_size-at<4 || value[at++]!=i+1 || value[at++]!=1) return INTERNAL;
            f.id=i+1;
        } else {
            if (value_size-at<15) return INTERNAL;
            f.id=number(value+at,4);
            f.constraint_id=number(value+at+4,4);
            f.default_value=number(value+at+8,5);
            at+=13;
            if (!f.id || f.id>last_column || (i && fields[i-1].id>=f.id) ||
                f.default_value>NO_DEFAULT || f.constraint_id>last_constraint) return INTERNAL;
        }
        f.flags=value[at++];
        f.name=decode_name(&at);
        if (!f.name || f.flags>2 || (format==2 && !!f.flags!=!!f.constraint_id)) return INTERNAL;
        if (f.flags==2) { primary=i; ++keys; }
        fields[i]=f;
    }
    return at==value_size && keys==1 ? 0 : INTERNAL;
}
uint64_t sql_schema(void) {
    unsigned char k[5]={0x12};
    encode(k+1,4,table_id);
    return lookup(k,5,INTERNAL) ? INTERNAL : decode_schema();
}

// Enumerate actual IDs, then perform point lookups after draining the single
// tree cursor. Both missing pairs and one-sided name/definition loss are fatal.
static unsigned *startup_ids,*startup_constraints;
static size_t constraint_count,constraint_capacity;
static int remember_constraint(unsigned id) {
    if (constraint_count==constraint_capacity) {
        size_t n=constraint_capacity ? constraint_capacity*2 : 256;
        if (n>SIZE_MAX/sizeof(unsigned)) return INTERNAL;
        unsigned *p=realloc(startup_constraints,n*sizeof(unsigned));
        if (!p) return INTERNAL;
        startup_constraints=p;
        constraint_capacity=n;
    }
    startup_constraints[constraint_count++]=id;
    return 0;
}
uint64_t sql_live_count(void) { return live; }
uint64_t sql_range(uint64_t lo, uint64_t hi);
uint64_t sql_row(void);
uint64_t sql_check_definition(uint64_t ordinal) {
    if (!ordinal || ordinal>live) return INTERNAL;
    Word id=startup_ids[ordinal-1];
    name_count=table_name=0;
    table_id=id;
    if (sql_schema() || sql_find(table_name) || table_id!=id) return INTERNAL;
    for (unsigned i=0;i<field_count;++i)
        if (fields[i].constraint_id && remember_constraint(fields[i].constraint_id)) return INTERNAL;
    if (migration_fd>=0) {
        if (sql_range(0,UINT32_MAX)) return INTERNAL;
        uint64_t status;
        while ((status=sql_row())==1) {}
        if (status) return INTERNAL;
    }
    return 0;
}
uint64_t sql_check_count(void) {
    unsigned char lo=0x11,hi=0x13;
    if (range(&lo,1,&hi,1)) return INTERNAL;
    Word count=0, names_seen=0;
    int found;
    while ((found=next_pair())==1) {
        if (key[0]==0x11) { ++names_seen; continue; }
        if (key[0]!=0x12 || key_size!=5 || count>=live) return INTERNAL;
        Word id=number(key+1,4);
        if (!id || id>last_id || (format==1 && id!=count+1)) return INTERNAL;
        if (!(count%1024)) {
            unsigned *more=realloc(startup_ids,(count+1024)*sizeof(unsigned));
            if (!more) return INTERNAL;
            startup_ids=more;
        }
        startup_ids[count++]=id;
    }
    return found<0 || names_seen!=live || count!=live ? INTERNAL : 0;
}
uint64_t sql_fields(void) { return field_count; }
uint64_t sql_field(uint64_t index) { return fields[index].name; }
uint64_t sql_flags(uint64_t index) { return fields[index].flags; }
void sql_define(uint64_t name, uint64_t flags) {
    fields[field_count++]=(Field){.name=name,.flags=flags,.default_value=NO_DEFAULT};
}

static size_t encode_name(unsigned char *p, unsigned id) {
    size_t n=strlen(names[id]);
    *p=(unsigned char)n;
    memcpy(p+1,names[id],n);
    return n+1;
}
static size_t encode_schema(unsigned char *out) {
    size_t at=0;
    out[at++]=format;
    if (format==1) out[at++]=1;
    else {
        encode(out+at,4,layout);
        encode(out+at+4,4,last_column);
        at+=8;
    }
    at+=encode_name(out+at,table_name);
    out[at++]=field_count;
    for (unsigned i=0;i<field_count;++i) {
        Field f=fields[i];
        if (format==1) { out[at++]=i+1; out[at++]=1; }
        else {
            encode(out+at,4,f.id);
            encode(out+at+4,4,f.constraint_id);
            encode(out+at+8,5,f.default_value);
            at+=13;
        }
        out[at++]=f.flags;
        at+=encode_name(out+at,f.name);
    }
    return at;
}
static int save_name(unsigned name, int op) {
    unsigned char k[64]={0x11}, id[4];
    size_t n=strlen(names[name]);
    memcpy(k+1,names[name],n);
    encode(id,4,table_id);
    return record(op,k,n+1,id,op==8 ? 0 : 4);
}
static int save_schema(int op) {
    unsigned char k[5]={0x12};
    encode(k+1,4,table_id);
    int status=record(op,k,5,value,op==8 ? 0 : encode_schema(value));
    batch=0;
    return status;
}
static int assign_columns(void) {
    layout=1;
    last_column=field_count;
    for (unsigned i=0;i<field_count;++i) {
        fields[i].id=i+1;
        if (fields[i].flags) {
            if (last_constraint==UINT32_MAX) return LIMIT;
            fields[i].constraint_id=++last_constraint;
        }
    }
    return 0;
}
uint64_t sql_create(void) {
    if (last_id==UINT32_MAX) return LIMIT;
    table_id=++last_id;
    ++live;
    int err=assign_columns();
    if (!err) err=save_meta();
    if (!err) err=save_name(table_name,6);
    return err ? err : save_schema(6);
}
#include "../preview/origin.h"

void sql_assign(uint64_t i, uint64_t biased, uint64_t null) {
    if (want_details && statement==UPDATE_K) assignments[i]=1;
    fields[i].biased=biased;
    fields[i].null=null;
}
static void row_key(unsigned char *k, Word pk) {
    k[0]=0x20;
    encode(k+1,4,table_id);
    encode(k+5,4,pk);
}
uint64_t sql_read(uint64_t i) {
    return fields[i].null ? 4294967296ULL : fields[i].biased;
}
uint64_t sql_present(void) {
    if (expired()) return TX_TIMEOUT;
    unsigned char k[9];
    row_key(k,fields[primary].biased);
    int err=lookup(k,9,1);
    return err==1 ? 0 : err ? err : DUP_KEY;
}
uint64_t sql_stage(uint64_t op) {
    unsigned char k[9];
    row_key(k,fields[primary].biased);
    if (want_details && record_origins(op)) return LIMIT;
    ++affected;
    if (op==8) return stage(8,k,sizeof k,NULL,0);
    size_t prefix=layout==1 ? 2 : 5;
    size_t at=prefix+(field_count+7)/8;
    memset(value,0,at);
    if (layout==1) value[0]=value[1]=1;
    else { value[0]=2; encode(value+1,4,layout); }
    for (unsigned i=0;i<field_count;++i) {
        if (i==primary) continue;
        if (fields[i].null) value[prefix+i/8]|=1u<<(i%8);
        else {
            encode(value+at,4,fields[i].biased);
            at+=4;
        }
    }
    return stage(op,k,sizeof k,value,at);
}
void sql_project(uint64_t i) {
    column(names[fields[i].name],"INTEGER");
    projection[projected++]=i;
}
static unsigned char lower[9],upper[9];
uint64_t sql_range(uint64_t lo, uint64_t hi) {
    // A primary key equality against a bound NULL never matches.
    if (lo==SQL_NULL && hi==SQL_NULL) {
        cursor=stop=pending=0;
        return 0;
    }
    row_key(lower,lo);
    row_key(upper,hi);
    return range(lower,9,upper,9) ? INTERNAL : 0;
}
#ifdef NX_SQL
static int can_park_after_read(void) {
    return view_state==VIEW_PENDING && reusable_view && !writer_view &&
           !isolated && protocol==5 && tx==IDLE && statement==SELECT_K;
}
#endif
uint64_t sql_last_point(uint64_t k) {
#ifdef NX_SQL
    // A NULL lookup never opens a cursor and still needs a generation check.
    if (k!=SQL_NULL && (can_park_after_read() ||
        (joining_point() && same_reader() && view_state==VIEW_DIRECT &&
         has_snapshot && !parked_view && !visible && (follow==FOLLOW_NONE || follow==FOLLOW_INNER))))
        expect_park=VIEW_LAST_POINT;
#endif
    return sql_range(k,k);
}
void sql_range_literals(uint64_t lo,uint64_t hi) {
#ifdef NX_SQL
    int resumed=lo==hi && view_state==VIEW_PENDING && !has_snapshot &&
        !uncached_input && !staged && auto_update();
    if ((can_park_after_read() || pinned_update() || resumed) && lo && lo<=hi && hi<MAX_SQL) {
        range_lo_at=lo;
        range_hi_at=hi;
    }
#else
    (void)lo; (void)hi;
#endif
}
uint64_t sql_last_range(uint64_t lo, uint64_t hi) {
#ifdef NX_SQL
    if (lo<=hi && hi<=UINT32_MAX && can_park_after_read()) expect_park=VIEW_LAST_RANGE;
#endif
    return sql_range(lo,hi);
}
static size_t row_payload(unsigned field_count, Word layout,
                          const unsigned char *value, size_t value_size) {
    size_t prefix=layout==1 ? 2 : 5;
    size_t at=prefix+(field_count+7)/8;
    if (value_size<at || (layout==1 ? number(value,2)!=0x0101 :
                          value[0]!=2 || number(value+1,4)!=layout)) return 0;
    return at;
}
static int decode_row(Field *fields, unsigned field_count, unsigned primary, Word layout,
                      const unsigned char *key, const unsigned char *value, size_t value_size) {
    size_t prefix=layout==1 ? 2 : 5;
    size_t at=row_payload(field_count,layout,value,value_size);
    if (!at) return INTERNAL;
    for (unsigned i=0;i<field_count;++i) {
        fields[i].null=(value[prefix+i/8]>>(i%8))&1;
        if (fields[i].null) {
            if (fields[i].flags) return INTERNAL;
        } else if (i==primary) fields[i].biased=number(key+5,4);
        else {
            if (at+4>value_size) return INTERNAL;
            fields[i].biased=number(value+at,4);
            at+=4;
        }
    }
    if (at!=value_size) return INTERNAL;
    return 0;
}
// Both row bounds start with the same tag. The remaining eight bytes
// are the big-endian table id and biased primary key, in that order.
static uint64_t row_key_suffix(const unsigned char *p) {
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    uint64_t x;
    memcpy(&x,p+1,sizeof x);
    return __builtin_bswap64(x);
#else
    return number(p+1,8);
#endif
}
static int row_in_range(const unsigned char *p) {
    if (p[0]!=lower[0] || p[0]!=upper[0]) return 0;
    uint64_t x=row_key_suffix(p);
    return x>=row_key_suffix(lower) && x<=row_key_suffix(upper);
}
// Both callers check the deadline before inspecting any input. The
// pointers remain valid only until the next cursor operation.
static int row_after_deadline(const unsigned char **k,const unsigned char **v,size_t *n) {
#ifdef NX_SQL
    int borrow=statement==SELECT_K || (statement==UPDATE_K && tx==ACTIVE &&
        writer_view && !memcmp(lower,upper,sizeof lower));
    if (protocol!=5 || !borrow || !buffered_row(k,v,n))
#endif
    {
        int found=next_pair();
        if (!found) return 0;
        if (found<0 || key_size!=9) return INTERNAL;
        *k=key;
        *v=value;
        *n=value_size;
    }
    return row_in_range(*k) ? 1 : INTERNAL;
}
uint64_t sql_row(void) {
    const unsigned char *k,*v;
    size_t n;
    if (expired()) return TX_TIMEOUT;
    int found=row_after_deadline(&k,&v,&n);
    if (found!=1) return found;
    if (decode_row(fields,field_count,primary,layout,k,v,n)) return INTERNAL;
#ifdef NX_SQL
    if (follow==FOLLOW_INNER) return INTERNAL; // duplicate outer point
    if (follow==FOLLOW_OUTER) {
        if (n+19!=slice_width || slice_offset>slice_width-4 ||
            (slice_offset!=11 && slice_offset<19)) return INTERNAL;
        memcpy(follow_key+VIEW_PREFIX,slice_offset==11 ? k+5 : v+(slice_offset-19),4);
        follow=FOLLOW_INNER;
    }
#endif
    // Only UPDATE overwrites the decoded values before staging index keys.
    if (statement==UPDATE_K) memcpy(previous,fields,field_count*sizeof *fields);
    return 1;
}
static size_t integer_bytes(int64_t x);
uint64_t sql_emit(void) {
    if (!projected) return 0;
#ifdef NX_SQL
    Json *r=tx==ACTIVE && protocol==5 && !isolated
        ? json_object_new_array_ext((int)projected) : json_object_new_array();
#else
    Json *r=json_object_new_array();
#endif
    if (!r) return INTERNAL;
    // The same byte charge as append_row_to: brackets, separators,
    // integer or null literals and one extra byte for the row separator.
    size_t bytes=2;
    for (unsigned i=0;i<projected;++i) {
        Field f=fields[projection[i]];
        int64_t x=f.null ? 0 : (int64_t)f.biased-2147483648LL;
        Json *v=f.null ? NULL : json_object_new_int64(x);
        if ((!f.null && !v) || add(r,v)) {
            json_object_put(v);
            json_object_put(r);
            return INTERNAL;
        }
        bytes+=f.null ? 5 : integer_bytes(x)+1;
    }
    result_bytes+=bytes;
    if (result_bytes>MAX_FRAME) { json_object_put(r); return LIMIT; }
    return store_row(rows,r);
}
