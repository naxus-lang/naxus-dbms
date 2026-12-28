// Bounded copies of a reader's already validated page output. The tree
// reader chooses a contiguous run and checks both query bounds.
#ifdef NX_SQL
enum { LEAF_SLOTS=64, LEAF_BYTES=4096 };
typedef struct {
    U pos, bytes;
    uint32_t length;
    uint16_t begin, stop; // Exclusive stop, zero for a run through the last slot.
    uint32_t page_crc, run_crc;
} LeafTag;
typedef struct {
    U token, seq;
    uint32_t hand;
    uint64_t candidates[128];
    LeafTag tag[LEAF_SLOTS];
    unsigned char body[LEAF_SLOTS][LEAF_BYTES];
} LeafBuffer;
static LeafBuffer *leaf_buffer;
static int leaf_budget;
static U reserve_leaf_buffer(U budget) {
    leaf_budget=budget>=sizeof(LeafBuffer) && session==TX_VIEW && sql_view_buffer();
    return leaf_budget ? sizeof(LeafBuffer) : 0;
}

// Only a reusable read-only worker may retain data between statements.
// Its view is pinned anew after checking the five files and the head.
static int leaf_view(void) {
    return leaf_budget && wal_enabled && !recovering && session==TX_VIEW &&
        mode==4 && branch_peer<0 && active && !active->length && !frozen &&
        !queued && sql_view_buffer();
}
static uint32_t leaf_crc(U bytes) {
    if (bytes<4 || bytes>CAP) exit(2);
    return (uint32_t)unpack(ptr(3,bytes-4,4),4);
}
// Runs at different slots can share the same page CRC. Both ends of the
// run must be protected so a damaged tag cannot omit requested rows.
// These bytes never leave this process.
static uint32_t leaf_run_crc(const unsigned char *p,unsigned length,uint16_t begin,uint16_t stop) {
    uint32_t bounds=begin|((uint32_t)stop<<16);
    uint32_t body=value_crc(p,length);
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    return ~__crc32w(~body,bounds);
#else
    return (uint32_t)crc32(body,(const Bytef *)&bounds,sizeof bounds);
#endif
}
// One bit per ring slot. Hash collisions only increase the number of
// checked tags. The page, generation and CRC checks remain authoritative.
static unsigned leaf_bucket(U pos,U begin) {
    return (unsigned)((pos ^ (pos>>8) ^ (pos>>16) ^ begin)&127);
}
// The low word holds a one-based handle, the high word the exclusive stop.
// Probing must not read or validate payload
// bytes that a narrower query may never visit.
U bk_leaf_find(U pos,U bytes,U begin) {
    LeafBuffer *b=leaf_buffer;
    if (!b || !leaf_view() || b->token!=token || b->seq!=seq) return 0;
    uint64_t mask=b->candidates[leaf_bucket(pos,begin)];
    while (mask) {
        unsigned i=(unsigned)__builtin_ctzll(mask);
        mask&=mask-1;
        LeafTag *t=b->tag+i;
        if (t->begin==begin && t->pos==pos && t->bytes==bytes && t->page_crc==leaf_crc(bytes))
            return ((U)t->stop<<32)|(i+1);
    }
    return 0;
}
// The reader is the sole owner. No other page may be loaded or saved
// between lookup and copy while it checks the query boundaries.
U bk_leaf_load(U handle,U pos,U bytes,U begin) {
    LeafBuffer *b=leaf_buffer;
    U stop=handle>>32;
    handle=(uint32_t)handle;
    if (!b || !leaf_view() || b->token!=token || b->seq!=seq || !handle || handle>LEAF_SLOTS) return 0;
    U i=handle-1;
    LeafTag *t=b->tag+i;
    if (!t->length || t->begin!=begin || t->stop!=stop || t->pos!=pos || t->bytes!=bytes || t->page_crc!=leaf_crc(bytes)) return 0;
    if (t->length>LEAF_BYTES || leaf_run_crc(b->body[i],t->length,t->begin,t->stop)!=t->run_crc)
        return (U)-1;
    memcpy(ptr(37,0,t->length),b->body[i],t->length);
#ifdef NX_FAULTS
    const char *path=getenv("NX_SQL_LEAF_TRACE");
    if (path) {
        FILE *f=fopen(path,"a");
        if (!f || fprintf(f,"%llu %llu %u %u\n",seq,pos,t->length,t->begin)<0 || fclose(f)) exit(7);
    }
#endif
    return t->length;
}
void bk_leaf_save(U pos,U bytes,U begin,U stop,U n) {
    if (!n || n>LEAF_BYTES || begin>=128 || stop>=128 || (stop && stop<=begin) || !leaf_view()) return;
    if (!leaf_buffer) {
        leaf_buffer=calloc(1,sizeof *leaf_buffer);
        if (!leaf_buffer) { leaf_budget=0; return; }
        leaf_buffer->token=token;
        leaf_buffer->seq=seq;
    }
    LeafBuffer *b=leaf_buffer;
    if (b->token!=token || b->seq!=seq) return;
    // Keep only one candidate per start position as upper bounds change.
    U old=(uint32_t)bk_leaf_find(pos,bytes,begin);
    U i=old ? old-1 : b->hand++ % LEAF_SLOTS;
    LeafTag *prior=b->tag+i;
    uint64_t bit=UINT64_C(1)<<i;
    if (prior->length) b->candidates[leaf_bucket(prior->pos,prior->begin)]&=~bit;
    b->candidates[leaf_bucket(pos,begin)]|=bit;
    memcpy(b->body[i],ptr(37,0,n),n);
    b->tag[i]=(LeafTag){pos,bytes,(uint32_t)n,(uint16_t)begin,(uint16_t)stop,leaf_crc(bytes),
                       leaf_run_crc(b->body[i],(unsigned)n,(uint16_t)begin,(uint16_t)stop)};
}
#else
U bk_leaf_find(U pos,U bytes,U begin) { (void)pos; (void)bytes; (void)begin; return 0; }
U bk_leaf_load(U handle,U pos,U bytes,U begin) { (void)handle; (void)pos; (void)bytes; (void)begin; return 0; }
void bk_leaf_save(U pos,U bytes,U begin,U stop,U n) { (void)pos; (void)bytes; (void)begin; (void)stop; (void)n; }
#endif
