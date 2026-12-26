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
    put(c,"name",str(name));
    put(c,"type",str(type));
    add(columns,c);
}

static int append_row_to(Json *a,Json *r) {
    result_bytes+=strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN))+1;
    if (result_bytes>MAX_FRAME) { json_object_put(r); return LIMIT; }
    return add(a,r) ? INTERNAL : 0;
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
    row_key(lower,lo);
    row_key(upper,hi);
    return range(lower,9,upper,9) ? INTERNAL : 0;
}
static int decode_row(Field *fields, unsigned field_count, unsigned primary, Word layout,
                      const unsigned char *key, const unsigned char *value, size_t value_size) {
    size_t prefix=layout==1 ? 2 : 5;
    size_t at=prefix+(field_count+7)/8;
    if (value_size<at || (layout==1 ? value[0]!=1 || value[1]!=1 :
                          value[0]!=2 || number(value+1,4)!=layout)) return INTERNAL;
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
uint64_t sql_row(void) {
    if (expired()) return TX_TIMEOUT;
    int found=next_pair();
    if (!found) return 0;
    if (found<0 || key_size!=9 || memcmp(key,lower,9)<0 || memcmp(key,upper,9)>0 ||
        decode_row(fields,field_count,primary,layout,key,value,value_size)) return INTERNAL;
    memcpy(previous,fields,sizeof fields);
    return 1;
}
uint64_t sql_emit(void) {
    if (!projected) return 0;
    Json *r=json_object_new_array();
    for (unsigned i=0;i<projected;++i) {
        Field f=fields[projection[i]];
        add(r,f.null ? NULL : json_object_new_int64((int64_t)f.biased-2147483648LL));
    }
    return append_row(r);
}
