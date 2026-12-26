// Remember the last assignment by stable identity, separately from final
// equality. An explicit SET can assign exactly the value of a DEFAULT.
enum { MAX_ORIGINS=524288 };
typedef struct {
    unsigned table,pk,column,statement;
    const char *source;
} Origin;
static int want_details;
static unsigned origin_count,origin_capacity,origin_mark,script_number,rewrite_column;
static unsigned char assignments[128];
static Origin *origins;

static int trace_column(unsigned id,const char *source) {
    if (origin_count==MAX_ORIGINS) return LIMIT;
#ifdef NX_FAULTS
    if (origin_count>=1 && getenv("NX_PREVIEW_FEW_ORIGINS")) return LIMIT;
#endif
    if (origin_count==origin_capacity) {
        unsigned n=origin_capacity ? origin_capacity*2 : 256;
        Origin *p=realloc(origins,n*sizeof *p);
        if (!p) return LIMIT;
        origins=p;
        origin_capacity=n;
    }
    origins[origin_count++]=(Origin){table_id,fields[primary].biased,id,script_number,source};
    return 0;
}

static int record_origins(unsigned op) {
    if (op==8) return trace_column(0,statement==DROP_K ? "dropTable" : "delete");
    if (statement==ALTER_K) {
        Field last=fields[field_count-1];
        return trace_column(rewrite_column,last.id!=rewrite_column ? "dropColumn" :
                            last.default_value==NO_DEFAULT ? "implicitNull" : "backfill");
    }
    for (unsigned i=0;i<field_count;++i) {
        if (statement==UPDATE_K && !assignments[i]) continue;
        const char *source=statement==UPDATE_K ? "update" : assignments[i] ? "default" : "insert";
        if (trace_column(fields[i].id,source)) return LIMIT;
    }
    memset(assignments,0,sizeof assignments);
    return 0;
}

static int origin_order(const void *left,const void *right) {
    const Origin *a=left,*b=right;
    if (a->table!=b->table) return a->table<b->table ? -1 : 1;
    if (a->pk!=b->pk) return a->pk<b->pk ? -1 : 1;
    if (a->column!=b->column) return a->column<b->column ? -1 : 1;
    return (int)a->statement-(int)b->statement;
}

static const Origin *last_origin(unsigned table,unsigned pk,unsigned column) {
    Origin end={table,pk,column,INT_MAX,NULL};
    size_t lo=0,hi=origin_count;
    while (lo<hi) {
        size_t mid=lo+(hi-lo)/2;
        if (origin_order(&origins[mid],&end)<0) lo=mid+1;
        else hi=mid;
    }
    if (!lo) return NULL;
    const Origin *o=&origins[lo-1];
    return o->table==table && o->pk==pk && o->column==column ? o : NULL;
}
