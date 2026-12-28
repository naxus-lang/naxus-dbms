// The exclusive mount and session lock pin the tree for one SELECT. Reuse
// verified COPY bytes, never statement identifiers, row data or query plans.
typedef struct {
    size_t offset, request, reply;
} CatalogPage;
static struct {
    Word token, seq;
    int enabled, checked;
    size_t count, used;
    CatalogPage pages[8];
    unsigned char bytes[16384];
} catalog_pages;

static void forget_catalog_pages(void) {
    catalog_pages.enabled=catalog_pages.checked=0;
    catalog_pages.count=catalog_pages.used=0;
}

static void begin_catalog_read(void) {
    catalog_pages.enabled=storage.root>=0 && tx==IDLE && statement==SELECT_K &&
                          !esql_is_preview();
    catalog_pages.checked=0;
}

// Always read the first page from the tree. resident_resume verifies the
// head, nodes, log directory and both WAL files before exposing any reply.
static void checked_catalog_root(void) {
    if (catalog_pages.token!=db_token || catalog_pages.seq!=base_seq) {
        catalog_pages.count=catalog_pages.used=0;
        catalog_pages.token=db_token;
        catalog_pages.seq=base_seq;
    }
    catalog_pages.checked=1;
}

static int replay_catalog_page(const unsigned char *request_bytes,size_t bytes) {
    for (size_t i=0;i<catalog_pages.count;i++) {
        const CatalogPage *entry=&catalog_pages.pages[i];
        unsigned char *saved=catalog_pages.bytes+entry->offset;
        if (entry->request!=bytes || memcmp(saved,request_bytes,bytes)) continue;
        page.data=saved+bytes;
        page.borrowed=1;
        page.at=19;
        page.end=entry->reply-2;
        return 1;
    }
    return 0;
}

// Keep the exact lower and upper bounds, including continuation requests.
// Missing or oversized entries always go through the normal tree reader.
static void keep_catalog_page(const unsigned char *request_bytes,size_t bytes) {
    size_t reply=page.end+2;
    if (catalog_pages.count==sizeof catalog_pages.pages/sizeof catalog_pages.pages[0] ||
        bytes+reply>sizeof catalog_pages.bytes-catalog_pages.used) return;
    unsigned char *dest=catalog_pages.bytes+catalog_pages.used;
    memcpy(dest,request_bytes,bytes);
    memcpy(dest+bytes,page.data,reply);
    catalog_pages.pages[catalog_pages.count++]=(CatalogPage){catalog_pages.used,bytes,reply};
    catalog_pages.used+=bytes+reply;
}
