// Merge a bounded slice of the latest private keys with one pinned tree range.
// The base cursor remains untouched while a private tuple is returned.
static unsigned cursor, stop;
static int pending;
static unsigned char key[256], value[65536];
static size_t key_size, value_size;

static unsigned bound(const unsigned char *k, size_t n, int inclusive) {
    unsigned a=0,b=visible;
    while (a<b) {
        unsigned m=(a+b)/2;
        Edit e=edits[m];
        int c=compare_bytes(changes+e.at,e.k,k,n);
        if (c<0 || (!c && inclusive)) a=m+1;
        else b=m;
    }
    return a;
}

static int range(const unsigned char *lo, size_t l, const unsigned char *hi, size_t h) {
    cursor=bound(lo,l,0);
    stop=bound(hi,h,1);
    pending=-1;
    return base_range(lo,l,hi,h);
}

static int next_pair(void) {
    for (;;) {
        if (pending<0) pending=base_next();
        if (pending<0) return -1;
        if (cursor<stop) {
            Edit e=edits[cursor];
            int c=pending ? compare_bytes(changes+e.at,e.k,base_key,base_key_size) : -1;
            if (c<=0) {
                ++cursor;
                if (!c) pending=-1;
                if (e.op==8) continue;
                memcpy(key,changes+e.at,key_size=e.k);
                memcpy(value,changes+e.at+e.k+4,value_size=e.v);
                return 1;
            }
        }
        if (!pending) return 0;
        pending=-1;
        memcpy(key,base_key,key_size=base_key_size);
        memcpy(value,base_value,value_size=base_value_size);
        return 1;
    }
}
