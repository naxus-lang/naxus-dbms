// Both passes run on the same private branch. Render the actual planner's
// choices immediately before executing that tree, using the EXPLAIN renderer.
enum { MAX_COMPARE=16, COMPARE_BYTES=32768 };
enum { BEFORE_SQL=1, FILE_SQL, AFTER_SQL, DETAIL_SQL };
static struct {
    int phase;
    size_t count,at;
    Json *queries,*before[MAX_COMPARE],*output;
} probes;

uint64_t sql_preview_plan(void) {
    return probes.phase==BEFORE_SQL || probes.phase==AFTER_SQL;
}

static const char *check_probe(const char *text) {
    if (!text || !*text) return "INVALID_INPUT";
    if (strlen(text)>MAX_SQL) return "LIMIT_EXCEEDED";
    struct scanner p={.s=text};
    if (lex(&p)!=SELECT_K) return "INVALID_INPUT";
    int t;
    while ((t=lex(&p)) && t!=';') if (t==BAD) return "SYNTAX_ERROR";
    return t && lex(&p) ? "INVALID_INPUT" : NULL;
}
static const char *probe_text(size_t i) {
    Json *v=item(probes.queries,i);
    if (!json_object_is_type(v,json_type_string)) return NULL;
    const char *s=json_object_get_string(v);
    return strlen(s)==(size_t)json_object_get_string_len(v) ? s : NULL;
}
static Json *probe_side(Json *r) {
    Json *side=json_object_new_object();
    if (get(r,"error")) put(side,"error",json_object_get(get(r,"error")));
    else {
        ident(side,"rowCount",json_object_array_length(get(r,"rows")));
        put(side,"columns",json_object_get(get(r,"columns")));
        put(side,"plan",json_object_get(get(r,"plan")));
    }
    return side;
}
static int same_types(Json *a, Json *b) {
    if (json_object_array_length(a)!=json_object_array_length(b)) return 0;
    for (size_t i=0;i<json_object_array_length(a);++i)
        if (!json_object_equal(get(item(a,i),"type"),get(item(b,i),"type"))) return 0;
    return 1;
}

// SQL's typed output has one canonical JSON representation for each value.
// Compare the whole tuple (including NULL) and merge runs, not just sets.
typedef struct { Json *row; const char *text; } BagRow;
static int row_order(const void *a,const void *b) {
    return strcmp(((const BagRow *)a)->text,((const BagRow *)b)->text);
}
static BagRow *ordered_rows(Json *rows,size_t n) {
    BagRow *list=calloc(n+1,sizeof *list);
    if (!list) return NULL;
    for (size_t i=0;i<n;++i) {
        list[i].row=item(rows,i);
        list[i].text=json_object_to_json_string_ext(list[i].row,JSON_C_TO_STRING_PLAIN);
    }
    qsort(list,n,sizeof *list,row_order);
    return list;
}
static int compare_bags(Json *out,Json *left,Json *right,size_t budget) {
    size_t n=json_object_array_length(left),m=json_object_array_length(right);
    BagRow *a=ordered_rows(left,n),*b=ordered_rows(right,m);
    if (!a || !b) return INTERNAL;
    Samples changes=samples(budget);
    size_t removed=0,added=0;
    for (size_t i=0,j=0;i<n || j<m;) {
        BagRow first=(j==m || (i<n && row_order(a+i,b+j)<0)) ? a[i] : b[j];
        size_t x=i,y=j;
        while (i<n && !row_order(a+i,&first)) ++i;
        while (j<m && !row_order(b+j,&first)) ++j;
        size_t old=i-x,now=j-y;
        if (old==now) continue;
        if (old>now) removed+=old-now;
        else added+=now-old;
        Json *v=json_object_new_object();
        put(v,"row",json_object_get(first.row));
        ident(v,"before",old);
        ident(v,"after",now);
        remember_sample(&changes,v);
    }
    free(a);
    free(b);
    ident(out,"addedRows",added);
    ident(out,"removedRows",removed);
    put(out,"rowsChanged",json_object_new_boolean(changes.count!=0));
    put(out,"changes",sample_summary(changes));
    return 0;
}
// Query blocks and sources retain their syntax order for the same SELECT.
// Describe individual changed fields so a lookup choice in a subquery can
// be located without treating the entire outer plan as a replacement.
static void plan_fields(Json *changes,size_t query,int source,Json *a,Json *b) {
    for (int pass=0;pass<2;++pass) {
        Json *obj=pass ? b : a;
        if (!obj) continue;
        json_object_object_foreach(obj,name,unused) {
            (void)unused;
            if (source<0 && !strcmp(name,"sources")) continue;
            Json *x=get(a,name),*y=get(b,name);
            if ((pass && x) || json_object_equal(x,y)) continue;
            Json *change=json_object_new_object();
            add(changes,change);
            ident(change,"queryId",query);
            if (source>=0) ident(change,"source",source);
            put(change,"field",str(name));
            if (x) put(change,"before",json_object_get(x));
            if (y) put(change,"after",json_object_get(y));
        }
    }
}
static Json *plan_changes(Json *left,Json *right) {
    Json *changes=json_object_new_array();
    Json *a=get(left,"queries"),*b=get(right,"queries");
    size_t n=json_object_array_length(a),m=json_object_array_length(b);
    for (size_t q=0;q<n || q<m;++q) {
        Json *x=item(a,q),*y=item(b,q);
        if (json_object_equal(x,y)) continue;
        plan_fields(changes,q,-1,x,y);
        Json *xs=get(x,"sources"),*ys=get(y,"sources");
        size_t l=xs ? json_object_array_length(xs) : 0,r=ys ? json_object_array_length(ys) : 0;
        for (size_t j=0;j<l || j<r;++j)
            plan_fields(changes,q,j,j<l ? item(xs,j) : NULL,j<r ? item(ys,j) : NULL);
    }
    return changes;
}
static int compare_probe(Json *a,Json *b,size_t budget) {
    Json *out=json_object_new_object();
    add(probes.output,out);
    ident(out,"comparison",probes.at+1);
    put(out,"before",probe_side(a));
    put(out,"after",probe_side(b));
    if (get(a,"error") || get(b,"error")) {
        put(out,"status",str("unavailable"));
        return 0;
    }
    Json *x=get(a,"columns"),*y=get(b,"columns");
    Json *paths=plan_changes(get(a,"plan"),get(b,"plan"));
    put(out,"planChanged",json_object_new_boolean(json_object_array_length(paths)!=0));
    put(out,"planChanges",paths);
    put(out,"columnsChanged",json_object_new_boolean(!json_object_equal(x,y)));
    if (!same_types(x,y)) {
        put(out,"status",str("incompatible"));
        return 0;
    }
    put(out,"status",str("compared"));
    return compare_bags(out,get(a,"rows"),get(b,"rows"),budget);
}

// Make room for mandatory plans/columns and totals before rejecting an
// otherwise comparable result. Keep whole examples from earlier queries.
static int comparisons_fit(size_t budget) {
    if (wire_bytes(probes.output)<=budget) return 1;
    for (size_t n=json_object_array_length(probes.output);n>0;--n) {
        Json *s=get(item(probes.output,n-1),"changes");
        if (!s || !json_object_array_length(get(s,"items"))) continue;
        put(s,"items",json_object_new_array());
        put(s,"omitted",json_object_get(get(s,"count")));
        if (wire_bytes(probes.output)<=budget) return 1;
    }
    return 0;
}

// A query can refer to objects that exist on only one side. Other errors
// (including capacity, cancellation and syntax) fail the whole preview.
static int unavailable_query(const char *code) {
    return !strcmp(code,"UNKNOWN_COLUMN") || !strcmp(code,"UNKNOWN_TABLE") ||
           !strcmp(code,"AMBIGUOUS_COLUMN") || !strcmp(code,"TYPE_ERROR") ||
           !strcmp(code,"GROUPING_ERROR") || !strcmp(code,"DIVISION_BY_ZERO") ||
           !strcmp(code,"NUMERIC_OUT_OF_RANGE");
}
