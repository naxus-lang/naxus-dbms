// The final view is pinned, either by the branch or by a private overlay.
// Only touched keys need point lookups. The first image kept by diff.h gives
// the original layout even after DROP or several ALTERs in a single commit.
typedef struct {
    unsigned name,count,pk;
    Word layout;
    Field fields[128];
} Shape;

static int original_schema(unsigned id) {
    unsigned char k[5]={0x12};
    encode(k+1,4,id);
    size_t lo=0,hi=distinct_keys;
    while (lo<hi) {
        size_t m=lo+(hi-lo)/2;
        Original *o=originals+m;
        if (compare_bytes(o->key,o->k,k,5)<0) lo=m+1;
        else hi=m;
    }
    if (lo==distinct_keys || compare_bytes(originals[lo].key,originals[lo].k,k,5))
        return open_id(id);
    Original *o=originals+lo;
    if (!o->existed) return NO_TABLE;
    table_name=0;
    table_id=id;
    memcpy(value,o->key+o->k,value_size=o->length);
    return decode_schema();
}

static void capture_shape(Shape *s) {
    s->name=table_name;
    s->count=field_count;
    s->pk=primary;
    s->layout=layout;
    memcpy(s->fields,fields,sizeof fields);
}
static int shape_pair(unsigned id,Shape *a,Shape *b) {
    unsigned char k[5]={0x12};
    encode(k+1,4,id);
    name_count=0;
    a->count=b->count=0;
    int err=original_schema(id);
    if (!err) capture_shape(a);
    else if (err!=NO_TABLE) return INTERNAL;
    err=lookup(k,5,NO_TABLE);
    if (err==NO_TABLE) return a->count ? 0 : INTERNAL;
    table_name=0;
    table_id=id;
    if (err || decode_schema()) return INTERNAL;
    capture_shape(b);
    return 0;
}

static Json *field_value(Field f) {
    return f.null ? NULL : json_object_new_int64((int64_t)f.biased-2147483648LL);
}

static int row_details(Original *o,Shape *a,Shape *b,Samples *out,size_t *cells) {
    int old=o->existed,now=o->delta!=3;
    unsigned id=number(o->key+1,4),pk=number(o->key+5,4);
    if (old && (!a->count || decode_row(a->fields,a->count,a->pk,a->layout,
                                       o->key,o->key+o->k,o->length))) return INTERNAL;
    if (now && (!b->count || lookup(o->key,9,INTERNAL) ||
                decode_row(b->fields,b->count,b->pk,b->layout,key,value,value_size))) return INTERNAL;
    Json *line=json_object_new_object(),*cols=json_object_new_array();
    ident(line,"tableId",id);
    put(line,"primaryKey",json_object_new_int64((int64_t)pk-2147483648LL));
    put(line,"change",str(deltas[o->delta-1]));
    if (old) put(line,"beforeTable",str(names[a->name]));
    if (now) put(line,"afterTable",str(names[b->name]));
    put(line,"columns",cols);
    unsigned i=0,j=0,n=old ? a->count : 0,m=now ? b->count : 0;
    while (i<n || j<m) {
        Field *x=i<n ? a->fields+i : NULL,*y=j<m ? b->fields+j : NULL;
        if (x && y && x->id!=y->id) {
            if (x->id<y->id) y=NULL;
            else x=NULL;
        }
        if (x) ++i;
        if (y) ++j;
        if (x && y && x->null==y->null && (x->null || x->biased==y->biased)) continue;
        unsigned column=x ? x->id : y->id;
        const Origin *why=last_origin(id,pk,column);
        if (!y && (!why || strcmp(why->source,"dropColumn"))) why=last_origin(id,pk,0);
        if (!why) return INTERNAL;
        Json *change=json_object_new_object();
        add(cols,change);
        ident(change,"columnId",column);
        ident(change,"statement",why->statement);
        put(change,"source",str(why->source));
        if (x) {
            put(change,"beforeName",str(names[x->name]));
            put(change,"before",field_value(*x));
        }
        if (y) {
            put(change,"afterName",str(names[y->name]));
            put(change,"after",field_value(*y));
        }
    }
    size_t count=json_object_array_length(cols);
    *cells+=count;
    if (count) remember_sample(out,line);
    else json_object_put(line); // Layout version changed, but the cells did not.
    return 0;
}

// Use inspect's public representation for columns, PK, NOT NULL, predicates,
// indexes and dependency edges. Only the object being compared is included.
static Json *definition(Object *only) {
    Object *saved=objects;
    size_t count=object_count;
    objects=only;
    object_count=only!=NULL;
    result_bytes=0;
    sections=COLUMNS|CONSTRAINTS|INDEXES|DEPENDENCIES;
    int rc=describe_objects();
    objects=saved;
    object_count=count;
    Json *m=metadata;
    metadata=NULL;
    if (rc) { json_object_put(m); return NULL; }
    return m;
}
static Json *part(Json *m,const char *section_name,unsigned id) {
    Json *a=get(m,section_name);
    if (!a) return NULL;
    for (size_t i=0;i<json_object_array_length(a);++i)
        if (json_object_get_uint64(get(item(a,i),"id"))==id) return item(a,i);
    return NULL;
}
static void schema_item(Samples *out,const char *kind,unsigned table,unsigned id,Json *a,Json *b) {
    if (json_object_equal(a,b)) return;
    Json *r=json_object_new_object();
    put(r,"kind",str(kind));
    ident(r,"tableId",table);
    ident(r,"id",id);
    if (a) put(r,"before",json_object_get(a));
    if (b) put(r,"after",json_object_get(b));
    remember_sample(out,r);
}
static void compare_parts(Samples *out,unsigned id,Json *a,Json *b,const char *section_name,const char *kind) {
    for (int pass=0;pass<2;++pass) {
        Json *list=get(pass ? b : a,section_name);
        if (!list) continue;
        for (size_t i=0;i<json_object_array_length(list);++i) {
            unsigned key=json_object_get_int64(get(item(list,i),"id"));
            Json *x=part(a,section_name,key);
            if (pass && x) continue;
            schema_item(out,kind,id,key,x,part(b,section_name,key));
        }
    }
}
static int table_details(Original *o,Samples *out) {
    unsigned id=number(o->key+1,4);
    Json *a=NULL,*b=NULL;
    name_count=0;
    if (o->existed) {
        if (original_schema(id)) return INTERNAL;
        if (!(a=definition(NULL))) return LIMIT;
    }
    if (o->delta!=3) {
        if (open_id(id)) { json_object_put(a); return INTERNAL; }
        if (!(b=definition(NULL))) { json_object_put(a); return LIMIT; }
    }
    schema_item(out,"table",id,id,get(a,"name"),get(b,"name"));
    compare_parts(out,id,a,b,"columns","column");
    compare_parts(out,id,a,b,"constraints","constraint");
    json_object_put(a);
    json_object_put(b);
    return 0;
}

static int object_details(Original *o,Samples *out) {
    // Named objects have immutable IDs. DROP + CREATE always has two keys.
    if (o->delta==2) return INTERNAL;
    int before=o->existed;
    unsigned char buf[65536];
    size_t n=o->length;
    if (before) memcpy(buf,o->key+o->k,n);
    else {
        if (lookup(o->key,o->k,INTERNAL)) return INTERNAL;
        memcpy(buf,value,n=value_size);
    }
    Object obj;
    if (decode_object(o->key,o->k,buf,n,&obj)) return INTERNAL;
    name_count=0;
    if (before ? original_schema(obj.owner) : open_id(obj.owner)) return INTERNAL;
    Json *m=definition(&obj);
    if (!m) return LIMIT;
    for (int index=0;index<=1;++index) {
        if (index ? !obj.idx : obj.kind==SECONDARY) continue;
        unsigned id=index ? obj.idx : obj.id;
        Json *v=part(m,index ? "indexes" : "constraints",id);
        if (!v) { json_object_put(m); return INTERNAL; }
        Json *edges=get(m,"dependencies"),*deps=json_object_new_array();
        put(v,"dependencies",deps);
        for (size_t i=0;i<json_object_array_length(edges);++i) {
            Json *e=item(edges,i);
            if (json_object_get_uint64(get(e,"id"))==id &&
                (!strcmp(string_field(e,"kind"),"index"))==index) add(deps,json_object_get(e));
        }
        schema_item(out,index ? "index" : "constraint",obj.owner,id,before ? v : NULL,before ? NULL : v);
    }
    json_object_put(m);
    return 0;
}

static int build_details(Json **out,size_t available) {
    if (origin_count) qsort(origins,origin_count,sizeof *origins,origin_order);
    size_t schema_budget=available;
    for (size_t i=0;i<distinct_keys;++i)
        if (originals[i].delta && originals[i].key[0]==0x20) { schema_budget/=2; break; }
    Samples schema=samples(schema_budget),lines=samples(available-schema_budget);
    size_t cells=0;
    int rc=0;
    unsigned table=0;
    Shape a={0},b={0};
    for (size_t i=0;i<distinct_keys;++i) {
        if (!(i%64) && sql_poll_query()) { rc=CANCELLED; break; }
        Original *o=&originals[i];
        if (!o->delta) continue;
        switch (o->key[0]) {
            case 0x12: rc=table_details(o,&schema); break;
            case 0x13: case 0x14: rc=object_details(o,&schema); break;
            case 0x20: {
                unsigned id=number(o->key+1,4);
                // All schema keys sort before row keys.
                if (!table) lines.bytes+=schema.bytes;
                if (id!=table) {
                    table=id;
                    rc=shape_pair(id,&a,&b);
                    if (rc) break;
                }
                rc=row_details(o,&a,&b,&lines,&cells);
                break;
            }
        }
        if (rc) break;
    }
    if (rc) {
        json_object_put(schema.items);
        json_object_put(lines.items);
        return rc;
    }
    *out=json_object_new_object();
    put(*out,"schema",sample_summary(schema));
    put(*out,"rows",sample_summary(lines));
    ident(*out,"changedCells",cells);
    return 0;
}
