// A preview owns only the mutable descriptors and this group's changes.
// The append-only suffix stays in the handle's arena beyond saved.length.
// A slot retired BEFORE the group can be reused by redo, but writing its
// new contents into the committed prefix could leak them on rollback/close.
struct Replacement {
    Replacement *next;
    U offset, length;
    unsigned char data[];
};

static void preview_write(U offset,const unsigned char *data,U n) {
    if (n>group_start-offset) fail(2);
    Preview *p=&call.db->preview;
    Replacement *item=malloc(sizeof *item+n);
    if (!item) fail(7);
    *item=(Replacement){p->replacements,offset,n};
    memcpy(item->data,data,n);
    p->replacements=item;
    KV_STOP("preview-replace");
}

// cover() has already limited the read to one contiguous active span.
// A prefetch may cross several replacements or extend into the suffix.
static const unsigned char *preview_read(const unsigned char *source,U *n) {
    U offset=(U)(source-active->bytes);
    if (offset>=group_start) return source;
    for (Replacement *item=call.db->preview.replacements;item;item=item->next) {
        if (offset<item->offset) {
            if (*n>item->offset-offset) *n=item->offset-offset;
        } else if (offset-item->offset<item->length) {
            U at=offset-item->offset;
            if (*n>item->length-at) *n=item->length-at;
            return item->data+at;
        }
    }
    return source;
}

static void publish_replacements(Preview *p) {
    for (Replacement *item=p->replacements;item;item=item->next)
        memcpy(active->bytes+item->offset,item->data,item->length);
}

static void discard_preview(Preview *p) {
    while (p->replacements) {
        Replacement *item=p->replacements;
        p->replacements=item->next;
        free(item);
    }
    free(p->map);
    free(p->spans);
    free(p->slots);
    *p=(Preview){0};
}

// Move scratch storage out of the invocation's cleanup list only after
// the complete operation (including validation of read results) succeeds.
static int save_preview(Preview *p) {
    if (!detach(holes)) return 7;
    p->map=holes;
    if (!detach(active->spans)) return 7;
    p->spans=active->spans;
    if (!detach(slots)) return 7;
    p->slots=slots;
    p->count=count;
    p->capacity=capacity;
    p->original=original;
    p->cursor=cursor;
    p->free_bytes=free_bytes;
    p->size=size;
    memcpy(p->footer,footer_bytes,FOOT);
    p->length=active->length;
    p->ranges=active->ranges;
    p->span_capacity=active->capacity;
    memcpy(p->bins,bins,sizeof bins);
    p->used_slots=used_slots;
    p->slot_capacity=slot_capacity;
    p->crc=group_crc;
    p->input_bytes=call.tx->bytes;
    p->operations=call.tx->count;
    return 0;
}

// Attach before the next reset_command so its allocation and CRC boundary
// is identical to advancing group_next in a single recovery invocation.
static void resume_preview(Preview *p) {
    if (p->map) *allocation(NULL)=holes=p->map;
    p->map=NULL;
    count=p->count;
    capacity=p->capacity;
    original=p->original;
    cursor=p->cursor;
    free_bytes=p->free_bytes;
    size=committed=p->size;
    memcpy(footer_bytes,p->footer,FOOT);
    group_start=active->length;
    active->bytes=call.db->arena[call.db->turn].data;
    active->length=p->length;
    active->ranges=p->ranges;
    active->capacity=p->span_capacity;
    active->spans=p->spans;
    if (p->spans) *allocation(NULL)=p->spans;
    p->spans=NULL;
    if (p->slots) *allocation(NULL)=slots=p->slots;
    p->slots=NULL;
    memcpy(bins,p->bins,sizeof bins);
    used_slots=p->used_slots;
    slot_capacity=p->slot_capacity;
    group_crc=p->crc;
    KV_STOP("preview-resume");
}
