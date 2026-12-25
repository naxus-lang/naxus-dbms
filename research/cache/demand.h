// The owner records only complete, unfiltered public ID ranges.
// Readers consult the ranges under the same lock as the cached values.
typedef struct { uint32_t lo, hi; } Coverage;
static Coverage ranges[16384];
static U covered_count, fill_lo, fill_hi;

static U first_range(U lo) {
    U a = 0, b = covered_count;
    while (a<b) {
        U m = (a+b)/2;
        if (ranges[m].hi<lo) a = m+1;
        else b = m;
    }
    return a;
}
static int covered(U lo, U hi) {
    U i = first_range(lo);
    return i<covered_count && ranges[i].lo<=lo && hi<=ranges[i].hi;
}

static void add_range(U lo, U hi) {
    U i = first_range(lo-1), j = i;
    while (j<covered_count && ranges[j].lo<=hi+1) {
        if (ranges[j].lo<lo) lo = ranges[j].lo;
        if (ranges[j].hi>hi) hi = ranges[j].hi;
        ++j;
    }
    if (i==j && covered_count==sizeof ranges/sizeof *ranges) {
        cache_state = BYPASS;
        free(articles);
        articles = NULL;
        return;
    }
    memmove(ranges+i+1,ranges+j,(covered_count-j)*sizeof *ranges);
    ranges[i] = (Coverage){lo,hi};
    covered_count = covered_count-(j-i)+1;
}
_Static_assert(sizeof(PublicCache)+sizeof ranges+64*sizeof(PublicValue)<=17*CHUNK,"demand budget");
