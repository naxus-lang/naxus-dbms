// Each record owns its dependency edges. A UNIQUE owns its index ID too.
// Names are presentation data. References in predicates use stable column IDs.
enum { SECONDARY=1, UNIQUE_RULE, CHECK_RULE, FOREIGN_RULE };
typedef struct {
    unsigned kind,id,owner,col,idx,target,ref,comparison,length;
    char name[64];
    unsigned char *code;
} Object;
static Object *objects;
static size_t object_count,capacity;
static unsigned char predicate[65536];
static size_t predicate_size;
static unsigned ref_table,ref_column;
static int field_position(unsigned id) {
    for (unsigned i=0;i<field_count;++i) if (fields[i].id==id) return (int)i;
    return -1;
}
static int object_push(Object o) {
    if (object_count==capacity) {
        size_t n=capacity ? capacity*2 : 32;
        if (n>SIZE_MAX/sizeof(Object)) return INTERNAL;
        Object *p=realloc(objects,n*sizeof(Object));
        if (!p) return INTERNAL;
        objects=p;
        capacity=n;
    }
    if (o.length) {
        unsigned char *copy=malloc(o.length);
        if (!copy) return INTERNAL;
        memcpy(copy,o.code,o.length);
        o.code=copy;
    } else o.code=NULL;
    objects[object_count++]=o;
    return 0;
}
static int decode_object(const unsigned char *key, size_t key_size, unsigned char *value,
                         size_t value_size, Object *out) {
    if (key_size!=5 || value_size<25 || value[0]!=1) return INTERNAL;
    Object o={.id=number(key+1,4),.kind=value[1],.owner=number(value+2,4),
              .col=number(value+6,4),.idx=number(value+10,4),
              .target=number(value+14,4),.ref=number(value+18,4),.comparison=value[22]};
    unsigned n=value[23];
    if (!o.id || !o.owner || o.owner>last_id || o.kind<SECONDARY || o.kind>FOREIGN_RULE ||
        key[0]!=(o.kind==SECONDARY ? 0x13 : 0x14) || !n || n>63 || value_size<24+n ||
        o.idx>last_index || (o.kind==SECONDARY ? o.id!=o.idx : o.id>last_constraint) ||
        !!o.idx!=(o.kind<=UNIQUE_RULE) || !!o.col!=(o.kind!=CHECK_RULE) ||
        !!o.target!=(o.kind==FOREIGN_RULE) || !!o.ref!=!!o.target) return INTERNAL;
    memcpy(o.name,value+24,n);
    for (unsigned j=0;j<n;++j) {
        unsigned char c=o.name[j];
        if (!(islower(c) || c=='_' || (j && isdigit(c)))) return INTERNAL;
    }
    o.length=value_size-24-n;
    if (o.length%8 || !!o.length!=(o.kind==CHECK_RULE) ||
        !!o.comparison!=!!o.length || o.comparison>8) return INTERNAL;
    o.code=value+24+n;
    *out=o;
    return 0;
}

static int load_objects(void) {
    for (size_t i=0;i<object_count;++i) free(objects[i].code);
    object_count=predicate_size=ref_table=ref_column=0;
    if (format==1) return 0;
    unsigned char lo=0x13,hi=0x15;
    if (range(&lo,1,&hi,1)) return INTERNAL;
    Word indexes=0,rules=0;
    int found;
    while ((found=next_pair())==1) {
        if (expired()) return TX_TIMEOUT;
        Object o;
        if (decode_object(key,key_size,value,value_size,&o)) return INTERNAL;
        if (o.idx) ++indexes;
        if (o.kind!=SECONDARY) ++rules;
        if (object_push(o)) return INTERNAL;
    }
    return found<0 || indexes!=index_count || rules!=rule_count ? INTERNAL : 0;
}

uint64_t sql_objects(void) { return object_count; }
uint64_t sql_table_id(void) { return table_id; }
uint64_t sql_owner(uint64_t i) { return objects[i].owner; }
uint64_t sql_kind(uint64_t i) { return objects[i].kind; }
uint64_t sql_target(uint64_t i) { return objects[i].target; }
uint64_t sql_matches(uint64_t i, uint64_t name) { return !strcmp(objects[i].name,names[name]); }
uint64_t sql_position(uint64_t i) {
    int p=field_position(objects[i].col);
    return p<0 ? 128 : p;
}
uint64_t sql_uses(uint64_t i, uint64_t field) {
    Object *o=objects+i;
    if (o->owner!=table_id) return 0;
    if (o->col==fields[field].id) return 1;
    for (unsigned j=0;j<o->length;j+=8) {
        Word op=number(o->code+j,8);
        if (op<=2 && op!=1) {
            j+=8;
            if (j>=o->length) return 1;
            if (op==2 && number(o->code+j,8)==fields[field].id) return 1;
        }
    }
    return 0;
}

// Serialized postfix operands: signed INTEGER literals biased by 2^31,
// column references by ID, never by ordinal.
uint64_t sql_instruction(uint64_t value, uint64_t field) {
    if (predicate_size+8>sizeof predicate) return LIMIT;
    if (field && value>=field_count) return INTERNAL;
    encode(predicate+predicate_size,8,field ? fields[value].id : value);
    predicate_size+=8;
    return 0;
}
uint64_t sql_code_length(uint64_t i) { return objects[i].length/8; }
uint64_t sql_comparison(uint64_t i) { return objects[i].comparison; }
uint64_t sql_instruction_at(uint64_t i, uint64_t at, uint64_t field) {
    Object *o=objects+i;
    if (at>=o->length/8) return 128;
    Word x=number(o->code+at*8,8);
    if (!field) return x;
    int pos=field_position(x);
    return pos<0 ? 128 : pos;
}
static int open_id(unsigned id) {
    table_name=0;
    table_id=id;
    return sql_schema();
}
uint64_t sql_reference(uint64_t name, uint64_t field) {
    unsigned original=table_id;
    int error=sql_find(name);
    if (error) return error;
    if (sql_schema()) return INTERNAL;
    if (fields[primary].name!=field) return BAD_DEFINITION;
    ref_table=table_id;
    ref_column=fields[primary].id;
    return open_id(original);
}
uint64_t sql_add_object(uint64_t kind, uint64_t name, uint64_t pos, uint64_t comparison) {
    if ((kind<=UNIQUE_RULE && last_index==UINT32_MAX) ||
        (kind!=SECONDARY && last_constraint==UINT32_MAX)) return LIMIT;
    Object o={.kind=kind,.owner=table_id,.comparison=comparison,.target=ref_table,
              .ref=ref_column,.length=predicate_size,.code=predicate};
    strcpy(o.name,names[name]);
    if (kind!=CHECK_RULE) o.col=fields[pos].id;
    if (kind<=UNIQUE_RULE) { o.idx=++last_index; ++index_count; }
    if (kind==SECONDARY) o.id=o.idx;
    else { o.id=++last_constraint; ++rule_count; }
    size_t n=strlen(o.name);
    if (n+24+o.length>sizeof value) return LIMIT;
    unsigned char k[5]={kind==SECONDARY ? 0x13 : 0x14};
    encode(k+1,4,o.id);
    value[0]=1;
    value[1]=kind;
    encode(value+2,4,o.owner);
    encode(value+6,4,o.col);
    encode(value+10,4,o.idx);
    encode(value+14,4,o.target);
    encode(value+18,4,o.ref);
    value[22]=comparison;
    value[23]=n;
    memcpy(value+24,o.name,n);
    memcpy(value+24+n,predicate,o.length);
    int err=object_push(o);
    if (!err) err=record(6,k,5,value,24+n+o.length);
    return err ? err : save_meta();
}
uint64_t sql_remove_object(uint64_t i) {
    Object *o=objects+i;
    unsigned char k[5]={o->kind==SECONDARY ? 0x13 : 0x14};
    encode(k+1,4,o->id);
    if (o->idx) --index_count;
    if (o->kind!=SECONDARY) --rule_count;
    if (batch && changes[batch]!=8) batch=0;
    return stage(8,k,5,NULL,0);
}
uint64_t sql_save_meta(void) { return save_meta(); }

// Validate untrusted programs before any evaluation. Exactly one or two
// terminated arithmetic expressions must be present, with no stack underflow.
static int valid_program(Object *o) {
    unsigned depth=0,parts=0;
    for (unsigned j=0;j<o->length;j+=8) {
        Word op=number(o->code+j,8);
        if (op==0 || op==2) {
            j+=8;
            if (j>=o->length) return 0;
            Word arg=number(o->code+j,8);
            if (op==0 ? arg>SQL_NULL : (arg>UINT32_MAX || field_position(arg)<0)) return 0;
            ++depth;
        } else if (op==1) {
            if (!depth) return 0;
        } else if (op==44) {
            if (depth!=1) return 0;
            depth=0;
            ++parts;
        } else {
            if (depth<2 || (op!=43 && op!=45 && op!=42 && op!=47)) return 0;
            --depth;
        }
    }
    return depth==0 && parts==(o->comparison>=7 ? 1 : 2);
}
static int compare_ids(const void *a,const void *b) {
    unsigned x=*(const unsigned *)a,y=*(const unsigned *)b;
    return (x>y)-(x<y);
}
uint64_t sql_check_objects(void) {
    for (size_t i=0;i<object_count;++i) {
        Object *o=objects+i;
        if (o->kind!=SECONDARY && remember_constraint(o->id)) return INTERNAL;
        name_count=0;
        if (open_id(o->owner) || (o->col && field_position(o->col)<0) ||
            (o->kind==CHECK_RULE && !valid_program(o))) return INTERNAL;
        if (o->target) {
            name_count=0;
            if (open_id(o->target) || fields[primary].id!=o->ref) return INTERNAL;
        }
        for (size_t j=0;j<i;++j) {
            Object *p=objects+j;
            if (o->idx && o->idx==p->idx) return INTERNAL;
            if (!strcmp(o->name,p->name) && ((o->idx && p->idx) ||
                (o->kind!=SECONDARY && p->kind!=SECONDARY && o->owner==p->owner))) return INTERNAL;
        }
    }
    if (constraint_count>1) {
        qsort(startup_constraints,constraint_count,sizeof(unsigned),compare_ids);
        for (size_t i=1;i<constraint_count;++i)
            if (startup_constraints[i-1]==startup_constraints[i]) return INTERNAL;
    }
    free(startup_constraints);
    free(startup_ids);
    startup_constraints=startup_ids=NULL;
    constraint_count=constraint_capacity=0;
    return 0;
}
