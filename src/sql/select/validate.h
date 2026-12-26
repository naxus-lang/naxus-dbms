// Keep EXPLAIN distinct from rows and from potentially committing commands.
static int plan_number(Json *r,const char *field,int64_t lo,int64_t hi) {
    Json *v=get(r,field);
    return json_object_is_type(v,json_type_int) && json_object_get_int64(v)>=lo &&
           json_object_get_int64(v)<=hi;
}
static int valid_plan(Json *p) {
    if (!json_object_is_type(p,json_type_object)) return 0;
    Json *blocks=get(p,"queries");
    if (!json_object_is_type(blocks,json_type_array) || !json_object_array_length(blocks)) return 0;
    for (size_t i=0;i<json_object_array_length(blocks);++i) {
        Json *b=item(blocks,i);
        if (!json_object_is_type(b,json_type_object) || !plan_number(b,"id",i,i) ||
            !(i ? is_text(b,"kind","IN") || is_text(b,"kind","EXISTS") : is_text(b,"kind","SELECT")) ||
            !json_object_is_type(get(b,"filter"),json_type_boolean) ||
            !json_object_is_type(get(b,"having"),json_type_boolean) ||
            !plan_number(b,"groupKeys",0,128) || !plan_number(b,"aggregates",0,MAX_SQL)) return 0;
        Json *a=get(b,"sources");
        if (!json_object_is_type(a,json_type_array)) return 0;
        size_t n=json_object_array_length(a);
        if (n>2 || (n==2 ? !is_text(b,"join","INNER") && !is_text(b,"join","LEFT") : get(b,"join")!=NULL))
            return 0;
        for (size_t j=0;j<n;++j) {
            Json *s=item(a,j);
            if (!json_object_is_type(s,json_type_object) || !plan_number(s,"tableId",1,UINT32_MAX)) return 0;
            const char *alias=string_field(s,"alias");
            if (!alias || !*alias || strlen(alias)>63 ||
                strspn(alias,"abcdefghijklmnopqrstuvwxyz0123456789_")!=strlen(alias)) return 0;
            int index=is_text(s,"node","IndexLookup"), lookup=index || is_text(s,"node","PrimaryKeyLookup");
            if (!lookup && !is_text(s,"node","TableScan")) return 0;
            if (index ? !plan_number(s,"indexId",1,UINT32_MAX) : get(s,"indexId")!=NULL) return 0;
            if (lookup ? !plan_number(s,"columnId",1,UINT32_MAX) : get(s,"columnId")!=NULL) return 0;
            if (j && lookup ? !plan_number(s,"outerColumnId",1,UINT32_MAX) : get(s,"outerColumnId")!=NULL) return 0;
        }
    }
    return 1;
}
static int valid_number_text(Json *v,int average) {
    if (!json_object_is_type(v,json_type_string)) return 0;
    const char *s=json_object_get_string(v);
    if (strlen(s)!=(size_t)json_object_get_string_len(v)) return 0;
    const char *p=s+(*s=='-');
    size_t n=strspn(p,"0123456789");
    if (!n || (n>1 && *p=='0')) return 0;
    if (average) return n<=10 && p[n]=='.' && p[n+1] && strlen(p+n+1)<=36 &&
                        strspn(p+n+1,"0123456789")==strlen(p+n+1);
    if (p[n]) return 0;
    errno=0;
    strtoll(s,NULL,10);
    return !errno;
}
static int valid_select(Json *r) {
    Json *cols=get(r,"columns"), *rows=get(r,"rows");
    for (size_t i=0;i<json_object_array_length(cols);++i) {
        Json *c=item(cols,i);
        int integer=is_text(c,"type","INTEGER"), big=is_text(c,"type","BIGINT");
        int numeric=is_text(c,"type","NUMERIC"), boolean=is_text(c,"type","BOOLEAN");
        if (!integer && !big && !numeric && !boolean) return 0;
        for (size_t j=0;j<json_object_array_length(rows);++j) {
            Json *v=item(item(rows,j),i);
            if (!v) continue;
            if (integer && (!json_object_is_type(v,json_type_int) || json_object_get_int64(v)<INT32_MIN ||
                            json_object_get_int64(v)>INT32_MAX)) return 0;
            if (boolean && !json_object_is_type(v,json_type_boolean)) return 0;
            if ((big || numeric) && !valid_number_text(v,numeric)) return 0;
        }
    }
    return 1;
}
