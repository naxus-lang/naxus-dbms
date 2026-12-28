// Each statement appends one COPY block per operation. Offsets in the read
// index point into immutable tuples. Sorting never reorders the WAL input.
typedef struct { unsigned at, k, v, op; } Edit;
static Edit edits[SQL_CHANGE_BYTES/11]; // two fields, two lengths, at least one key byte
static unsigned visible, staged, batch, affected, required_role;

static void clear_changes(void) {
    used_change=4;
    operations=visible=staged=batch=required_role=0;
}

static int compare_bytes(const void *a, size_t n, const void *b, size_t m) {
    int c=memcmp(a,b,n<m ? n : m);
    return c ? c : (n>m)-(n<m);
}
static int compare_edits(const void *a, const void *b) {
    const Edit *x=a, *y=b;
    int c=compare_bytes(changes+x->at,x->k,changes+y->at,y->k);
    return c ? c : (x->at>y->at)-(x->at<y->at);
}

static int stage(int op, const void *key, size_t k, const void *value, size_t v) {
    if (!k || k>256 || v>65536 || staged>=sizeof edits/sizeof *edits ||
        used_change+10+k+v+(batch ? 0 : 26)>SQL_CHANGE_BYTES) return LIMIT;
    if (!batch) {
        if (operations>=64) return LIMIT;
        ++operations;
        batch=used_change;
        changes[batch]=op;
        memcpy(changes+batch+5,header,19);
        used_change+=26; // includes the two-byte trailer
    }
    if (op!=changes[batch]) return INTERNAL;
    unsigned char *p=changes+used_change-2;
    encode(p,2,2);
    encode(p+2,4,k);
    memcpy(p+6,key,k);
    encode(p+6+k,4,v);
    if (v) memcpy(p+10+k,value,v);
    encode(p+10+k+v,2,65535);
    edits[staged++]=(Edit){used_change+4,k,v,op};
    used_change+=10+k+v;
    encode(changes+batch+1,4,used_change-batch-5);
    return 0;
}

// CREATE writes three distinct internal operations.
static int record(int op, const void *key, size_t k, const void *value, size_t v) {
    batch=0;
    return stage(op,key,k,value,v);
}

// A statement only sees preceding statements. A repeated key in this statement
// is reported before publishing its index or invoking the commit child.
uint64_t sql_seal(void) {
    if (visible==staged) return 0;
    unsigned first=visible;
    if (staged-first>1) {
        qsort(edits+first,staged-first,sizeof *edits,compare_edits);
        for (unsigned i=first+1;i<staged;++i) {
            Edit x=edits[i-1],y=edits[i];
            if (!compare_bytes(changes+x.at,x.k,changes+y.at,y.k)) return DUP_KEY;
        }
    }
    // Both slices are already unique and sorted. A shared endpoint still
    // needs the merge, where the newer statement replaces the previous one.
    if (!first || compare_bytes(changes+edits[first-1].at,edits[first-1].k,
                                changes+edits[first].at,edits[first].k)<0) {
        visible=staged;
        batch=0;
        return 0;
    }
    qsort(edits,staged,sizeof *edits,compare_edits);
    visible=0;
    for (unsigned i=0;i<staged;++i) {
        Edit y=edits[i];
        if (visible) {
            Edit x=edits[visible-1];
            if (!compare_bytes(changes+x.at,x.k,changes+y.at,y.k)) --visible;
        }
        edits[visible++]=y;
    }
    staged=visible;
    batch=0;
    return 0;
}
