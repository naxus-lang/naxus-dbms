#include "tree.h"

// The caller holds the SQL session lock across the entire statement.
// Consume one verified COPY page at a time, including point lookups.
static struct {
    unsigned char *data, upper[256];
    size_t at, end, high, count;
    int borrowed;
} page;
#include "catalog-pages.h"

static int reap(void) {
    if (!page.borrowed) free(page.data);
    page.borrowed=0;
    page.data=NULL;
    page.at=page.end=page.count=0;
    return 0;
}
uint64_t sql_release(void) { return reap(); }

static int read_page(const unsigned char *lo,size_t l) {
    if (esql_is_preview()) {
        PREVIEW_POINT("page");
        if (poll_client() || expired()) return INTERNAL;
    }
    unsigned char request_bytes[31+512];
    size_t bytes=tuple(request_bytes,lo,l,page.upper,page.high);
    reap();
    int catalog=catalog_pages.enabled && catalog_pages.checked &&
                lo[0]>=0x11 && lo[0]<=page.upper[0] && page.upper[0]<=0x15;
    if (catalog && replay_catalog_page(request_bytes,bytes)) return 0;
    if (esql_tree_page(request_bytes,bytes,&page.data,&page.end)) return INTERNAL;
    if (catalog) keep_catalog_page(request_bytes,bytes);
    else if (catalog_pages.enabled && !catalog_pages.checked && has_snapshot &&
             l==1 && page.high==1 && lo[0]==0x10 && page.upper[0]==0x10) checked_catalog_root();
    page.at=19;
    return 0;
}

static int base_range(const unsigned char *lo,size_t l,const unsigned char *hi,size_t h) {
    if (!l || l>256 || !h || h>256) return INTERNAL;
    memcpy(page.upper,hi,h);
    page.high=h;
    return read_page(lo,l);
}

static int base_next(void) {
    if (page.at==page.end && page.count==PAGE_ROWS) {
        // Least key strictly greater than the last one, with a 256-byte cap.
        unsigned char lo[256];
        size_t n=base_key_size;
        memcpy(lo,base_key,n);
        if (n<sizeof lo) lo[n++]=0;
        else {
            while (n && lo[n-1]==255) --n;
            if (!n) return 0;
            ++lo[n-1];
        }
        if (compare_bytes(lo,n,page.upper,page.high)>0) return 0;
        if (read_page(lo,n)) return -1;
    }
    if (page.at==page.end) return 0;
    const unsigned char *p=page.data+page.at;
    base_key_size=number(p+2,4);
    memcpy(base_key,p+6,base_key_size);
    base_value_size=number(p+6+base_key_size,4);
    memcpy(base_value,p+10+base_key_size,base_value_size);
    page.at+=10+base_key_size+base_value_size;
    ++page.count;
    return 1;
}

uint64_t sql_launch(uint64_t mode) {
    reap();
    if (mode==4) {
        // One exclusive handle pins the same root from BEGIN to COMMIT.
        if (tx==ACTIVE) return 0;
        esql_tree_version(&db_token,&base_seq);
        has_snapshot=1;
        clear_changes();
        return 0;
    }
    if (esql_is_preview() || mode!=6 || (!has_snapshot && tx!=ACTIVE)) return INTERNAL;
    if (expired()) return TX_TIMEOUT;
    if (!operations || operations>64 || base_seq==ULLONG_MAX || !admit()) return LIMIT;
    if (!storage_valid()) return INTERNAL;
    encode(changes,4,operations);
    switch (esql_tree_apply(db_token,base_seq,changes,used_change,operations)) {
        case 0: return 0;
        case 5: return DUP_KEY;
        case 6: return LIMIT;
        case 8: return UNKNOWN;
        case 10: return CONFLICT;
        case TX_TIMEOUT: return TX_TIMEOUT;
        default: return INTERNAL;
    }
}
