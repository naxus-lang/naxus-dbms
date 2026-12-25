// Private NXA experiment. The owner is the only writer.
// It is either a complete set of public rows or entirely bypassed.
#ifndef PUBLIC_LIMIT
#define PUBLIC_LIMIT 32768
#endif
typedef struct {
    uint32_t id;
    uint16_t bytes;
    unsigned char data[518];
} PublicValue;
typedef struct {
    PublicValue values[PUBLIC_LIMIT];
    uint16_t order[PUBLIC_LIMIT];
    U used;
} PublicCache;
_Static_assert(PUBLIC_LIMIT<=32768 && sizeof(PublicCache)<=17*CHUNK,"public budget");
static PublicCache *articles;
enum { COLD, FILLING, COMPLETE, BYPASS };
static int cache_state;

static U public_lower(U id) {
    U lo = 0, hi = articles->used;
    while (lo<hi) {
        U m = (lo+hi)/2;
        if (articles->values[articles->order[m]].id<id) lo=m+1;
        else hi=m;
    }
    return lo;
}

static void public_change(U id, const unsigned char *data, U bytes) {
    if (cache_state!=COMPLETE && cache_state!=FILLING) return;
    U i = public_lower(id), n = articles->used;
    uint16_t *order = articles->order;
    int present = i<n && articles->values[order[i]].id==id;
    if (!data || !data[0]) {
        if (present) {
            uint16_t slot = order[i];
            memmove(order+i,order+i+1,(n-i-1)*sizeof(*order));
            order[--articles->used] = slot;
        }
        return;
    }
    if (!present) {
        if (n==PUBLIC_LIMIT) {
            cache_state = BYPASS;
            free(articles);
            articles = NULL;
            return;
        }
        uint16_t slot = order[n];
        memmove(order+i+1,order+i,(n-i)*sizeof(*order));
        order[i] = slot;
        ++articles->used;
    }
    PublicValue *v = articles->values+order[i];
    if (bytes<6 || bytes>sizeof v->data) exit(2);
    v->id = (uint32_t)id;
    v->bytes = (uint16_t)bytes;
    memcpy(v->data,data,bytes);
}

#ifdef NX_READ_WORKERS
#include "read-workers.h"
#else
#define public_stage public_change
#endif

// Called from the corresponding validated slice. Deltas remain private until
// WAL sync. Any later failure exits the owner and drops the entire cache.
void bk_public_put(U bytes) {
    if (cache_state==COMPLETE)
        public_stage(bk_get(0,6,4),ptr(0,14,bytes-14),bytes-14);
}
void bk_public_remove(void) {
    if (cache_state==COMPLETE) public_stage(bk_get(0,6,4),NULL,0);
}

U bk_public_range(void) {
    if (session!=TX_APPLY || article_range!=5) return 0;
    U lo = bk_get(0,6,4), hi = bk_get(0,14,4), score = bk_get(0,2,1);
    if (cache_state==COLD && lo==1 && hi==2147483647 && !score) {
        articles = calloc(1,sizeof *articles);
        if (!articles) { cache_state = BYPASS; return 0; }
        for (U i=0; i<PUBLIC_LIMIT; ++i) articles->order[i]=(uint16_t)i;
        cache_state = FILLING;
        return 0;
    }
    if (cache_state!=COMPLETE) return 0;
    U result = 1;  // zero requests a tree walk, one encodes an empty answer
    for (U i=public_lower(lo); i<articles->used; ++i) {
        PublicValue *v = articles->values+articles->order[i];
        if (v->id>hi) break;
        if (v->data[1]<score) continue;
        memcpy(ptr(36,0,v->bytes),v->data,v->bytes);
        bk_article_save(v->data[1],v->id,v->bytes);
        ++result;
    }
    return result;
}
