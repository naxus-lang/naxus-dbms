// Validate counts and complete examples before displaying a successful diff.
static int summary_ok(Json *s) {
    Json *a=get(s,"items");
    return json_object_is_type(a,json_type_array) && plan_number(s,"count",0,INT_MAX) &&
           plan_number(s,"omitted",0,INT_MAX) &&
           json_object_array_length(a)+json_object_get_uint64(get(s,"omitted"))==
           json_object_get_uint64(get(s,"count"));
}

static int cell_side(Json *v,const char *key,const char *name) {
    Json *cell;
    if (!json_object_object_get_ex(v,key,&cell)) return !get(v,name);
    return string_field(v,name) && (!cell || plan_number(v,key,INT32_MIN,INT32_MAX));
}
static int details_ok(Json *d,int completed) {
    Json *schema=get(d,"schema"),*rows=get(d,"rows");
    if (!summary_ok(schema) || !summary_ok(rows) ||
        !plan_number(d,"changedCells",0,DIFF_KEYS*256)) return 0;
    Json *a=get(schema,"items");
    for (size_t i=0;i<json_object_array_length(a);++i) {
        Json *v=item(a,i);
        int table=is_text(v,"kind","table");
        if ((!table && !is_text(v,"kind","column") && !is_text(v,"kind","index") &&
             !is_text(v,"kind","constraint")) || !plan_number(v,"tableId",1,UINT32_MAX) ||
            !plan_number(v,"id",1,UINT32_MAX) || (!get(v,"before") && !get(v,"after"))) return 0;
        for (int j=0;j<2;++j) {
            const char *key=j ? "after" : "before";
            int64_t id=json_object_get_int64(get(v,"id"));
            if (get(v,key) && (table ? !string_field(v,key) : !plan_number(get(v,key),"id",id,id))) return 0;
        }
    }
    a=get(rows,"items");
    size_t cells=0;
    for (size_t i=0;i<json_object_array_length(a);++i) {
        Json *v=item(a,i),*cols=get(v,"columns");
        int inserted=is_text(v,"change","inserted"),deleted=is_text(v,"change","deleted");
        if (!plan_number(v,"tableId",1,UINT32_MAX) || !plan_number(v,"primaryKey",INT32_MIN,INT32_MAX) ||
            !(inserted || deleted || is_text(v,"change","updated")) ||
            (!inserted && !string_field(v,"beforeTable")) || (!deleted && !string_field(v,"afterTable")) ||
            !json_object_is_type(cols,json_type_array) || !json_object_array_length(cols)) return 0;
        int64_t prev=0;
        cells+=json_object_array_length(cols);
        for (size_t j=0;j<json_object_array_length(cols);++j) {
            Json *c=item(cols,j);
            if (!plan_number(c,"columnId",prev+1,UINT32_MAX) ||
                !plan_number(c,"statement",1,completed) || !string_field(c,"source") ||
                (!get(c,"beforeName") && !get(c,"afterName")) ||
                !cell_side(c,"before","beforeName") || !cell_side(c,"after","afterName")) return 0;
            prev=json_object_get_int64(get(c,"columnId"));
        }
    }
    size_t total=json_object_get_uint64(get(d,"changedCells"));
    return cells<=total && (json_object_get_int(get(rows,"omitted")) ? cells<total : cells==total);
}

static int probe_values_ok(Json *columns,Json *values) {
    Json *r=json_object_new_object();
    put(r,"columns",json_object_get(columns));
    put(r,"rows",values);
    int ok=valid_rows(r,-1) && valid_select(r);
    json_object_put(r);
    return ok;
}
static int flag_is(Json *v,const char *name,int expected) {
    return json_object_is_type(get(v,name),json_type_boolean) &&
           json_object_get_boolean(get(v,name))==expected;
}
static int comparison_ok(Json *r,int ordinal) {
    if (!plan_number(r,"comparison",ordinal,ordinal)) return 0;
    Json *a=get(r,"before"),*b=get(r,"after");
    int unavailable=0;
    for (int i=0;i<2;++i) {
        Json *s=i ? b : a,*e=get(s,"error");
        if (e) {
            const char *code=string_field(e,"code");
            if (!code || !unavailable_query(code) || !flag_is(e,"retryable",0) ||
                get(s,"plan") || get(s,"rowCount") || get(s,"columns")) return 0;
            unavailable=1;
        } else if (!plan_number(s,"rowCount",0,QUERY_ROWS) || !valid_plan(get(s,"plan")) ||
                   !probe_values_ok(get(s,"columns"),json_object_new_array())) return 0;
    }
    if (unavailable) return is_text(r,"status","unavailable") && !get(r,"planChanged") && !get(r,"planChanges") &&
                            !get(r,"rowsChanged") && !get(r,"changes") &&
                            !get(r,"addedRows") && !get(r,"removedRows");
    Json *x=get(a,"columns"),*y=get(b,"columns");
    Json *changes_in_plan=plan_changes(get(a,"plan"),get(b,"plan"));
    int same=json_object_equal(changes_in_plan,get(r,"planChanges"));
    json_object_put(changes_in_plan);
    if (!same || !flag_is(r,"planChanged",!json_object_equal(get(a,"plan"),get(b,"plan"))) ||
        !flag_is(r,"columnsChanged",!json_object_equal(x,y))) return 0;
    if (!same_types(x,y)) return is_text(r,"status","incompatible") && !get(r,"rowsChanged") &&
                                !get(r,"changes") && !get(r,"addedRows") && !get(r,"removedRows");
    int n=json_object_get_int(get(a,"rowCount")),m=json_object_get_int(get(b,"rowCount"));
    Json *changes=get(r,"changes");
    if (!is_text(r,"status","compared") || !summary_ok(changes) ||
        !plan_number(r,"addedRows",0,m) || !plan_number(r,"removedRows",0,n)) return 0;
    int plus=json_object_get_int(get(r,"addedRows")),minus=json_object_get_int(get(r,"removedRows"));
    if (m-n!=plus-minus || !flag_is(r,"rowsChanged",plus+minus!=0)) return 0;
    Json *items=get(changes,"items"),*values=json_object_new_array();
    for (size_t i=0;i<json_object_array_length(items);++i) {
        Json *v=item(items,i);
        if (!plan_number(v,"before",0,n) || !plan_number(v,"after",0,m)) {
            json_object_put(values);
            return 0;
        }
        int diff=json_object_get_int(get(v,"after"))-json_object_get_int(get(v,"before"));
        if (!diff) { json_object_put(values); return 0; }
        if (diff>0) plus-=diff;
        else minus+=diff;
        add(values,json_object_get(get(v,"row")));
    }
    int omitted=json_object_get_int(get(changes,"omitted"));
    return probe_values_ok(x,values) && plus>=0 && minus>=0 &&
           (omitted ? plus+minus>=omitted : !plus && !minus);
}

static int reports_ok(Json *r,int completed) {
    Json *a=get(r,"comparisons");
    if (want_details ? !details_ok(get(r,"details"),completed) : get(r,"details")!=NULL) return 0;
    if (!probes.count) return !a;
    if (!json_object_is_type(a,json_type_array) || json_object_array_length(a)!=probes.count) return 0;
    for (size_t i=0;i<probes.count;++i) if (!comparison_ok(item(a,i),i+1)) return 0;
    return 1;
}
