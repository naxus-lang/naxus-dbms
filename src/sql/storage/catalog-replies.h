// Per pinned view, in the connection process. Keep only complete catalog COPY
// replies. Statement-local identifiers, plans, rows and indexes are never saved.
enum { CATALOG_REPLIES=8 };
typedef struct {
    unsigned char key[64];
    size_t key_size, start, length;
} CatalogReply;
static struct {
    unsigned char data[sizeof range_input];
    CatalogReply entries[CATALOG_REPLIES];
    size_t count, used, hint;
    CatalogReply *building;
} catalog_replies;

static void discard_catalog_replies(void) {
    catalog_replies.count=catalog_replies.used=catalog_replies.hint=0;
    catalog_replies.building=NULL;
}

// A writer may carry definitions across its own row/index edits only.
// Do not infer this from the last SQL verb (a group can contain DDL).
static int row_changes_only(void) {
    if (staged!=visible || !visible) return 0;
    for (unsigned i=0;i<visible;++i) {
        unsigned kind=changes[edits[i].at];
        if (kind!=0x20 && kind!=0x30) return 0;
    }
    return 1;
}

// Only point lookups of metadata, names and definitions, and the one
// complete object range. Each allowed lower key implies a unique upper key.
static int catalog_range(const unsigned char *lo,size_t l,const unsigned char *hi,size_t h) {
    if (lo[0]==0x13) return l==1 && h==1 && hi[0]==0x15;
    return ((lo[0]==0x10 && l==1) || (lo[0]==0x11 && l>1 && l<=64) ||
            (lo[0]==0x12 && l==5)) && h==l && !memcmp(lo,hi,l);
}

static int replay_catalog(const unsigned char *lo,size_t l,const unsigned char *hi,size_t h) {
    catalog_replies.building=NULL;
    // BEGIN pins the same base until release. has_snapshot is statement-local.
    // Sealed edits are ordered by key, with all catalog keys before row keys.
    // After private DDL keep fetching definitions through the original path.
    int pinned=writer_view && tx==ACTIVE && view_state==VIEW_DIRECT &&
        staged==visible && (!visible || changes[edits[0].at]>=0x20);
    // A parked UPDATE can bind provisionally. The first uncached range
    // must validate its generation before even one row can be staged.
    int row=statement==INSERT_K || statement==UPDATE_K || statement==DELETE_K;
    int writing=writer_view && ((tx==IDLE && has_snapshot && (row || statement==BEGIN_K)) ||
        (tx==IDLE && statement==UPDATE_K && view_state==VIEW_PENDING) || (pinned && row));
    int reading=reusable_view && (has_snapshot || view_state==VIEW_PENDING);
    if ((!reading && !writing) || parked_view || !catalog_range(lo,l,hi,h)) return 0;
    // Repeated bindings usually consume definitions in the same order.
    // Still search all entries and compare the entire key on every hit.
    size_t i=catalog_replies.hint;
    for (size_t seen=0;seen<catalog_replies.count;++seen) {
        if (i>=catalog_replies.count) i=0;
        const CatalogReply *r=&catalog_replies.entries[i++];
        if (r->key_size!=l || memcmp(r->key,lo,l)) continue;
        catalog_replies.hint=i;
        memcpy(range_input,catalog_replies.data+r->start,r->length);
        range_at=0;
        range_end=r->length;
        return 1;
    }
    if (catalog_replies.count<CATALOG_REPLIES) {
        CatalogReply *r=&catalog_replies.entries[catalog_replies.count];
        memcpy(r->key,lo,l);
        r->key_size=l;
        r->start=catalog_replies.used;
        r->length=0;
        catalog_replies.building=r;
    }
    return 0;
}

static void capture_catalog(size_t bytes) {
    CatalogReply *r=catalog_replies.building;
    if (!r) return;
    if (bytes>sizeof catalog_replies.data-r->start-r->length) {
        catalog_replies.building=NULL;
        return;
    }
    memcpy(catalog_replies.data+r->start+r->length,range_input,bytes);
    r->length+=bytes;
}

static void complete_catalog(void) {
    CatalogReply *r=catalog_replies.building;
    if (!r) return;
    catalog_replies.used+=r->length;
    ++catalog_replies.count;
    catalog_replies.building=NULL;
}
