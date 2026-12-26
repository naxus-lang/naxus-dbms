// All persisted integers use big endian. ID 0 is reserved, table IDs never wrap.
// v1 has one INTEGER type; flags 0/1/2 denote nullable/required/primary.
typedef struct {
    unsigned name, flags;
    Word biased;
    int null;
} Field;
static Field fields[128];
static unsigned field_count, table_name, primary, projection[128], projected;
static Word table_id, last_id;
static size_t result_bytes;

static void column(const char *name, const char *type) {
    Json *c=json_object_new_object();
    put(c,"name",str(name));
    put(c,"type",str(type));
    add(columns,c);
}

static int append_row(Json *r) {
    result_bytes+=strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN))+1;
    if (result_bytes>MAX_FRAME) { json_object_put(r); return LIMIT; }
    return add(rows,r) ? INTERNAL : 0;
}

uint64_t sql_meta(void) {
    unsigned char k=0x10;
    if (lookup(&k,1,INTERNAL) || value_size!=5 || value[0]!=1) return INTERNAL;
    last_id=number(value+1,4);
    return 0;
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
uint64_t sql_schema(void) {
    unsigned char k[5]={0x12};
    encode(k+1,4,table_id);
    if (lookup(k,5,INTERNAL) || value_size<4 || value[0]!=1 || value[1]!=1) return INTERNAL;
    size_t at=2;
    unsigned name=decode_name(&at);
    if (!name || (table_name && name!=table_name) || at>=value_size) return INTERNAL;
    table_name=name;
    field_count=value[at++];
    if (!field_count || field_count>128) return INTERNAL;
    for (unsigned i=0;i<field_count;++i) {
        if (value_size-at<4 || value[at++]!=i+1 || value[at++]!=1) return INTERNAL;
        fields[i].flags=value[at++];
        fields[i].name=decode_name(&at);
        if (!fields[i].name || fields[i].flags>2) return INTERNAL;
        if (fields[i].flags==2) primary=i;
    }
    return at==value_size ? 0 : INTERNAL;
}
// During startup, validate both directions of each catalog entry. The
// version-1 allocator is dense because this format has no DROP operation.
uint64_t sql_last_id(void) { return last_id; }
uint64_t sql_check_definition(uint64_t id) {
    name_count=table_name=0;
    table_id=id;
    if (sql_schema() || sql_find(table_name) || table_id!=id) return INTERNAL;
    return 0;
}
uint64_t sql_check_count(void) {
    unsigned char lo=0x11,hi=0x13;
    if (range(&lo,1,&hi,1)) return INTERNAL;
    Word records=0;
    int found;
    while ((found=next_pair())==1) ++records;
    return found<0 || records!=2*last_id ? INTERNAL : 0;
}
uint64_t sql_fields(void) { return field_count; }
uint64_t sql_field(uint64_t index) { return fields[index].name; }
uint64_t sql_flags(uint64_t index) { return fields[index].flags; }
void sql_define(uint64_t name, uint64_t flags) {
    fields[field_count++]=(Field){.name=name,.flags=flags};
}

static size_t encode_name(unsigned char *p, unsigned id) {
    size_t n=strlen(names[id]);
    *p=(unsigned char)n;
    memcpy(p+1,names[id],n);
    return n+1;
}
uint64_t sql_create(void) {
    if (last_id==UINT32_MAX) return LIMIT;
    table_id=last_id+1;
    unsigned char meta[5]={1}, k[64]={0x10};
    encode(meta+1,4,table_id);
    int err=record(7,k,1,meta,5);
    if (err) return err;
    k[0]=0x11;
    size_t n=strlen(names[table_name]);
    memcpy(k+1,names[table_name],n);
    err=record(6,k,n+1,meta+1,4);
    if (err) return err;
    k[0]=0x12;
    encode(k+1,4,table_id);
    value[0]=1; // codec
    value[1]=1; // schema version
    size_t at=2+encode_name(value+2,table_name);
    value[at++]=field_count;
    for (unsigned i=0;i<field_count;++i) {
        value[at++]=i+1;
        value[at++]=1;
        value[at++]=fields[i].flags;
        at+=encode_name(value+at,fields[i].name);
    }
    return record(6,k,5,value,at);
}
void sql_assign(uint64_t i, uint64_t biased, uint64_t null) {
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
    ++affected;
    if (op==8) return stage(8,k,sizeof k,NULL,0);
    size_t at=2+(field_count+7)/8;
    memset(value,0,at);
    value[0]=value[1]=1;
    for (unsigned i=0;i<field_count;++i) {
        if (i==primary) continue;
        if (fields[i].null) value[2+i/8]|=1u<<(i%8);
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
uint64_t sql_row(void) {
    if (expired()) return TX_TIMEOUT;
    int found=next_pair();
    if (!found) return 0;
    size_t at=2+(field_count+7)/8;
    if (found<0 || key_size!=9 || memcmp(key,lower,9)<0 || memcmp(key,upper,9)>0 ||
        value_size<at || value[0]!=1 || value[1]!=1) return INTERNAL;
    for (unsigned i=0;i<field_count;++i) {
        fields[i].null=(value[2+i/8]>>(i%8))&1;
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
