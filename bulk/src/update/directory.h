// Updates never change key positions. A replacement reference overwrites
// one unrelated directory byte. Restore it and record membership changes
// until all patches are complete, so later copies cannot undo a splice.
static unsigned char toggles[16][128];
static U changed[16];

static unsigned char refresh_max[16];

void bk_update_seed(U h, U parent) {
    if (!article_index) return;
    if (h>=16 || parent>16384) exit(2);
    changed[h]=0;
    // The root has no parent summary. Compute it only for the fault oracle.
    public_max[h+19]=parent ? (unsigned char)bk_get(h+4,parent+17,1) : 0;
    refresh_max[h]=0;
#ifdef NX_FAULTS
    if (!parent) refresh_max[h]=1;
#endif
}

void bk_update_patch(U h, U at) {
    if (!article_index) return;
    if (h>=16 || at>=128) exit(2);
    U stride=h ? 20 : 26;
    unsigned char *dst=directory(h+19,stride)+at*stride;
    const unsigned char *src=directory(h+3,stride)+at*stride;
    dst[0]=src[0];
    if (src[1]==dst[1]) return;
    unsigned char old=public_max[h+19];
    if (src[1]>=128 && src[1]==old && dst[1]<old) refresh_max[h]=1;
    if (dst[1]>=128 && dst[1]>old) public_max[h+19]=dst[1];
    if ((dst[1]^src[1])&128) {
        if (changed[h]>=128) exit(2);
        toggles[h][changed[h]++]=(unsigned char)at;
    }
}

void bk_update_directory(U h, U n) {
    if (!article_index) return;
    if (h>=16 || n>128) exit(2);
    U stride=h ? 20 : 26;
    unsigned char *d=directory(h+19,stride);
    if (!changed[h] && !refresh_max[h]) return;
    U used=lower_slot(d,stride,n,255);
    for (U i=0; i<changed[h]; ++i) {
        U at=toggles[h][i], j=lower_slot(d,stride,used,at);
        if (at>=n) exit(2);
        if (d[at*stride+1]>=128) {
            if (used>=n) exit(2);
            for (U k=used; k>j; --k) d[k*stride]=d[(k-1)*stride];
            d[j*stride]=(unsigned char)at;
            ++used;
        } else {
            if (j>=used || d[j*stride]!=at) exit(2);
            for (U k=j+1; k<used; ++k) d[(k-1)*stride]=d[k*stride];
            d[--used*stride]=255;
        }
    }
    if (!refresh_max[h]) return;
    unsigned char high=0;
    for (U i=0; i<used; ++i) {
        U slot=d[i*stride];
        if (slot>=n) exit(2);
        if (d[slot*stride+1]>high) high=d[slot*stride+1];
    }
    public_max[h+19]=high;
}
