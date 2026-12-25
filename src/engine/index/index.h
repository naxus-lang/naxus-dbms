// NXA references reserve the high two bytes of their length field. Byte 0
// across the page is a dense list of public slots in key order, padded
// with 255. Byte 1 holds the row tag or the largest public child tag.
// The entire directory is sealed under the existing node checksum.
static unsigned char public_max[SLOTS];

U bk_article_indexed(void) { return article_index; }
void bk_article_create(void) { article_index = 1; }
void bk_article_paired(void) { article_index = 1; pair_stride = PAIR_PAGE; }

static void article_seal(U s, unsigned char *page, U bytes, U level, U n) {
    U stride = level ? 20 : 26;
    if (n>128 || bytes!=20+n*(stride+4)) exit(2);
    unsigned char *lengths = page+16+stride-4;
    U used = 0;
    unsigned char highest = 0;
    for (U i=0; i<n; ++i) {
        unsigned char tag = lengths[i*stride+1];
        if (tag>=128) {
            if (tag>224) exit(2);
            lengths[used++*stride] = (unsigned char)i;
            if (tag>highest) highest = tag;
        } else if (tag>(level ? 0 : 96)) exit(2);
    }
    while (used<n) lengths[used++*stride] = 255;
    public_max[s] = highest;
}

U bk_article_branch(U s, U size) {
    if (s>=SLOTS) exit(2);
    return article_index ? size+((U)public_max[s]<<16) : size;
}

U bk_reference_size(U s, U at) {
    return article_index ? bk_get(s,at+2,2) : bk_get(s,at,4);
}

// Fixed-width NXA references. Input slots 3..18 remain immutable while the
// operation constructs slots 19..34. One owner, one output page per level.
static unsigned char *directory(U slot, U stride) {
    return ptr(slot,12+stride,128*stride);
}

static U lower_slot(const unsigned char *d, U stride, U n, U key) {
    U lo = 0;
    while (lo<n) {
        U mid = (lo+n)/2;
        if (d[mid*stride]<key) lo = mid+1;
        else n = mid;
    }
    return lo;
}

// Insert and delete merge runs at their new offsets. Only the public
// entries in a surviving run move. Bytes copied from the old directory
// share space with unrelated references and must not leak past its end.
static U article_used_slots[16];

void bk_article_run(U h, U base, U first, U stop, U count) {
    if (!article_index) return;
    if (h>=16 || first>=stop || stop>count || count>128 || base+stop-first>128) exit(2);
    U stride = h ? 20 : 26;
    unsigned char *out = directory(h+19,stride);
    const unsigned char *in = directory(h+3,stride);
    U used = base ? article_used_slots[h] : 0;
    unsigned char high = base ? public_max[h+19] : 0;
    U clear = base;
    if (!first && !base) clear=lower_slot(in,stride,stop,stop);
    for (U i=clear; i<base+stop-first && out[i*stride]!=255; ++i) out[i*stride]=255;
    for (U j=first ? lower_slot(in,stride,count,first) : 0; j<count; ++j) {
        U slot = in[j*stride];
        if (slot>=stop) break;
        U k = base+slot-first;
        if (used>k) exit(2);
        if (first || base) out[used*stride]=(unsigned char)k;
        ++used;
        if (out[k*stride+1]>high) high=out[k*stride+1];
    }
    article_used_slots[h]=used;
    public_max[h+19]=high;
}

// One new or individually routed entry (including a split boundary).
void bk_article_add(U h, U at) {
    if (!article_index) return;
    if (h>=16 || at>=128) exit(2);
    U stride = h ? 20 : 26;
    unsigned char *d = directory(h+19,stride);
    if (!at) article_used_slots[h]=public_max[h+19]=0;
    d[at*stride]=255;
    unsigned char tag=d[at*stride+1];
    if (tag>=128) {
        if (article_used_slots[h]>at) exit(2);
        d[article_used_slots[h]++*stride]=(unsigned char)at;
        if (tag>public_max[h+19]) public_max[h+19]=tag;
    }
}

// Initial load has no source directory. Fault builds independently check
// every replacement, including padding, before the checksum is computed.
void bk_article_load_page(U h, U n) {
    if (!article_index) return;
    if (h>=16 || n>128) exit(2);
    U bytes=20+n*(h ? 24 : 30);
    article_seal(h+3,ptr(h+3,0,bytes),bytes,h,n);
}

#ifdef NX_FAULTS
static void verify_directory(U s, unsigned char *page, U bytes, U h) {
    unsigned char copy[16384];
    if (bytes>sizeof copy) exit(2);
    memcpy(copy,page,bytes);
    unsigned char expected=public_max[s];
    article_seal(s,copy,bytes,h,unpack(page+8,4));
    if (memcmp(copy,page,bytes) || (unpack(page+8,4) && public_max[s]!=expected)) exit(2);
}
#endif
