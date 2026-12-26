uint64_t sql_tables(void) {
    unsigned char lo=0x11,hi=0x12;
    column("table_id","INTEGER");
    column("table_name","TEXT");
    if (range(&lo,1,&hi,1)) return INTERNAL;
    Word count=0;
    for (;;) {
        int found=next_pair();
        if (!found) return count==live ? 0 : INTERNAL;
        if (found<0 || key_size<2 || key_size>64 || key[0]!=lo || value_size!=4) return INTERNAL;
        Word id=number(value,4);
        if (!id || id>last_id) return INTERNAL;
        Json *r=json_object_new_array();
        add(r,json_object_new_int64(id));
        add(r,json_object_new_string_len((char *)key+1,(int)key_size-1));
        int err=append_row(r);
        if (err) return err;
        ++count;
    }
}
static int describe_objects(void);
uint64_t sql_describe(void) {
    column("table_id","INTEGER");
    column("column_id","INTEGER");
    column("name","TEXT");
    column("type","TEXT");
    column("nullable","BOOLEAN");
    column("primary_key","BOOLEAN");
    for (unsigned i=0;i<field_count;++i) {
        Json *r=json_object_new_array();
        add(r,json_object_new_int64(table_id));
        add(r,json_object_new_int64(fields[i].id));
        add(r,str(names[fields[i].name]));
        add(r,str("INTEGER"));
        add(r,json_object_new_boolean(!fields[i].flags));
        add(r,json_object_new_boolean(fields[i].flags==2));
        if (append_row(r)) return LIMIT;
    }
    return describe_objects();
}

// Preserve v2/v3 rows. v4 can additionally request structured sections.
static Json *metadata;
static int sections;
enum { COLUMNS=1, CONSTRAINTS=2, INDEXES=4, DEPENDENCIES=8 };

static int requested_sections(Json *include) {
    if (!json_object_is_type(include,json_type_array) || !json_object_array_length(include)) return -1;
    const char *names[]={"columns","constraints","indexes","dependencies"};
    int mask=0;
    for (size_t i=0;i<json_object_array_length(include);++i) {
        Json *v=item(include,i);
        if (!json_object_is_type(v,json_type_string)) return -1;
        const char *s=json_object_get_string(v);
        if (strlen(s)!=(size_t)json_object_get_string_len(v)) return -1;
        int j=0;
        while (j<4 && strcmp(names[j],s)) ++j;
        if (j==4) return 0;
        if (mask&(1<<j)) return -1;
        mask|=1<<j;
    }
    return mask;
}
uint64_t sql_indexes(void) {
    column("index_id","INTEGER");
    column("index_name","TEXT");
    column("table_id","INTEGER");
    column("column_id","INTEGER");
    column("unique","BOOLEAN");
    column("constraint_id","INTEGER");
    for (size_t i=0;i<object_count;++i) {
        Object *o=objects+i;
        if (!o->idx) continue;
        Json *r=json_object_new_array();
        add(r,json_object_new_int64(o->idx));
        add(r,str(o->name));
        add(r,json_object_new_int64(o->owner));
        add(r,json_object_new_int64(o->col));
        add(r,json_object_new_boolean(o->kind==UNIQUE_RULE));
        add(r,o->kind==UNIQUE_RULE ? json_object_new_int64(o->id) : NULL);
        int err=append_row(r);
        if (err) return err;
    }
    return 0;
}
static void ident(Json *r,const char *key,Word x) { put(r,key,json_object_new_int64(x)); }
static Json *section(int mask,const char *key) {
    if (!(sections&mask)) return NULL;
    Json *a=json_object_new_array();
    put(metadata,key,a);
    return a;
}
static int meta_add(Json *a,Json *r) {
    if (!a) { json_object_put(r); return 0; }
    return append_row_to(a,r);
}
static int edge(Json *deps, const char *kind, Word id, Word owner, Word target, Word field) {
    if (!deps) return 0;
    Json *r=json_object_new_object();
    put(r,"kind",str(kind));
    ident(r,"id",id);
    ident(r,"tableId",owner);
    ident(r,"targetTableId",target);
    ident(r,"targetColumnId",field);
    return meta_add(deps,r);
}
static int describe_objects(void) {
    if (protocol<4) return 0;
    metadata=json_object_new_object();
    ident(metadata,"tableId",table_id);
    put(metadata,"name",str(names[table_name]));
    ident(metadata,"layout",layout);
    Json *cols=section(COLUMNS,"columns"),*rules=section(CONSTRAINTS,"constraints");
    Json *idx=section(INDEXES,"indexes"),*deps=section(DEPENDENCIES,"dependencies");
    for (unsigned i=0;i<field_count;++i) {
        Field f=fields[i];
        if (cols) {
            Json *c=json_object_new_object();
            ident(c,"id",f.id);
            put(c,"name",str(names[f.name]));
            put(c,"type",str("INTEGER"));
            put(c,"nullable",json_object_new_boolean(!f.flags));
            if (f.default_value!=NO_DEFAULT)
                put(c,"default",f.default_value==SQL_NULL ? NULL :
                    json_object_new_int64((int64_t)f.default_value-2147483648LL));
            if (meta_add(cols,c)) return LIMIT;
        }
        if (f.flags) {
            Json *r=json_object_new_object();
            ident(r,"id",f.constraint_id);
            put(r,"kind",str(f.flags==2 ? "PRIMARY KEY" : "NOT NULL"));
            ident(r,"columnId",f.id);
            if (meta_add(rules,r) || edge(deps,"constraint",f.constraint_id,table_id,table_id,f.id))
                return LIMIT;
        }
    }
    for (size_t i=0;i<object_count;++i) {
        Object *o=objects+i;
        if (o->target && (o->owner==table_id || o->target==table_id) &&
            edge(deps,"reference",o->id,o->owner,o->target,o->ref)) return LIMIT;
        if (o->owner!=table_id) continue;
        if (o->idx) {
            Json *r=json_object_new_object();
            ident(r,"id",o->idx);
            put(r,"name",str(o->name));
            ident(r,"columnId",o->col);
            put(r,"unique",json_object_new_boolean(o->kind==UNIQUE_RULE));
            if (o->kind==UNIQUE_RULE) ident(r,"constraintId",o->id);
            if (meta_add(idx,r) || edge(deps,"index",o->idx,table_id,table_id,o->col)) return LIMIT;
        }
        if (o->kind==SECONDARY) continue;
        Json *r=json_object_new_object();
        ident(r,"id",o->id);
        put(r,"name",str(o->name));
        const char *kinds[]={"","","UNIQUE","CHECK","FOREIGN KEY"};
        put(r,"kind",str(kinds[o->kind]));
        if (o->col) ident(r,"columnId",o->col);
        if (o->idx) ident(r,"indexId",o->idx);
        if (o->target) {
            ident(r,"referencesTableId",o->target);
            ident(r,"referencesColumnId",o->ref);
            put(r,"onDelete",str("RESTRICT"));
        }
        if (o->comparison) {
            const char *cmp[]={"","=","<>","<","<=",">",">=","IS NULL","IS NOT NULL"};
            put(r,"comparison",str(cmp[o->comparison]));
            Json *expr=json_object_new_array();
            put(r,"postfix",expr);
            for (unsigned j=0;j<o->length;j+=8) {
                Word op=number(o->code+j,8);
                if (op==0 || op==2) {
                    j+=8;
                    Word arg=number(o->code+j,8);
                    if (op==2) {
                        Json *col=json_object_new_object();
                        ident(col,"columnId",arg);
                        add(expr,col);
                    } else add(expr,arg==SQL_NULL ? NULL : json_object_new_int64((int64_t)arg-2147483648LL));
                } else if (op!=44) {
                    char symbol[2]={(char)op,0};
                    add(expr,str(op==1 ? "negate" : symbol));
                }
            }
            add(expr,str(cmp[o->comparison]));
        }
        if (meta_add(rules,r)) return LIMIT;
        for (unsigned j=0;j<field_count;++j)
            if (sql_uses(i,j) && edge(deps,"constraint",o->id,table_id,table_id,fields[j].id)) return LIMIT;
    }
    return 0;
}
