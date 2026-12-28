// Merge the sealed transaction with earlier committed keys. The engine
// still owns the pre-commit view here. Look up a key only on its first
// change. A refused or ambiguous commit terminates preview without a diff.
enum { DIFF_KEYS=32768, DIFF_BYTES=8*1024*1024 };
typedef struct {
    unsigned char *key;
    size_t k, length;
    int existed, delta;
} Original;
static Original *originals;
static size_t distinct_keys, diff_bytes;
static int diff_requested;

static void release_originals(Original *list,size_t count) {
    for (size_t i=0;i<count;++i) free(list[i].key);
    free(list);
}

// Ownership of each saved value moves once. An interrupted merge is
// terminal, so neither a one-shot worker nor a library retains either list.
static Original take_original(Original *o) {
    Original result=*o;
    o->key=NULL;
    return result;
}

static int preview_changes(void) {
    if (!diff_requested) return 0;
    size_t key_limit=DIFF_KEYS,byte_limit=DIFF_BYTES;
#ifdef NX_FAULTS
    if (getenv("NX_PREVIEW_FEW_KEYS")) key_limit=1;
    if (getenv("NX_PREVIEW_FEW_BYTES")) byte_limit=1;
#endif
    Original *merged=calloc(distinct_keys+visible+1,sizeof *merged);
    if (!merged) return INTERNAL;
    size_t old=0,n=0;
    int rc=INTERNAL;
    for (unsigned i=0;i<visible;++i) {
        if (!(i%64) && sql_poll_query()) { rc=CANCELLED; goto failed; }
        Edit e=edits[i];
        unsigned char *k=changes+e.at;
        int cmp=1;
        while (old<distinct_keys) {
            Original *o=&originals[old];
            cmp=compare_bytes(o->key,o->k,k,e.k);
            if (cmp>=0) break;
            merged[n++]=take_original(&originals[old++]);
        }
        Original *o=&merged[n++];
        if (!cmp) *o=take_original(&originals[old++]);
        else {
            if (n+distinct_keys-old>key_limit) { rc=LIMIT; goto failed; }
            if (base_range(k,e.k,k,e.k)) goto failed;
            int found=base_next();
            if (found<0 || (found && (base_key_size!=e.k || memcmp(base_key,k,e.k) ||
                                      base_next()!=0))) goto failed;
            o->existed=found;
            o->k=e.k;
            o->length=found ? base_value_size : 0;
            diff_bytes+=o->k+o->length;
            if (diff_bytes>byte_limit) { rc=LIMIT; goto failed; }
            o->key=malloc(o->k+o->length);
            if (!o->key) goto failed;
            memcpy(o->key,k,o->k);
            if (found) memcpy(o->key+o->k,base_value,o->length);
        }
        int present=e.op!=8;
        if (o->existed!=present) o->delta=present ? 1 : 3;
        else if (present && (o->length!=e.v || memcmp(o->key+o->k,k+e.k+4,e.v))) o->delta=2;
        else o->delta=0;
    }
    while (old<distinct_keys) merged[n++]=take_original(&originals[old++]);
    free(originals);
    originals=merged;
    distinct_keys=n;
    return 0;
failed:
    release_originals(merged,n);
    return rc;
}

static const char *const groups[]={"catalogKeys","rows","indexEntries","allocator"};
static const char *const deltas[]={"inserted","updated","deleted"};

static Json *preview_diff(void) {
    int counts[4][3]={{0}};
    for (size_t i=0;i<distinct_keys;++i) {
        Original o=originals[i];
        int group=o.key[0]==0x20 ? 1 : o.key[0]==0x30 ? 2 : o.key[0]==0x10 ? 3 : 0;
        if (o.delta) ++counts[group][o.delta-1];
    }
    Json *diff=json_object_new_object();
    for (int i=0;i<4;++i) {
        Json *d=json_object_new_object();
        for (int j=0;j<3;++j) put(d,deltas[j],json_object_new_int(counts[i][j]));
        put(diff,groups[i],d);
    }
    return diff;
}
