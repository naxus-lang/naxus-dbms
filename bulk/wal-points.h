// Naxus has already validated both endpoints, the key and its reference.
// On a fully saved generation, collect independent value reads only.
// No worker touches the mutable arenas, the index cache or stdout.
#include <dispatch/dispatch.h>
enum { POINTS=128, LANES=4, MAX_VALUE=4096 };
typedef struct {
    U pos, key, len, start, ns;
    unsigned char frame[262+4+MAX_VALUE+4];
} Point;
static Point points[POINTS];
static U queued;

static void read_lane(void *context, size_t lane) {
    (void)context;
    for (U i=lane; i<queued; i+=LANES) {
        Point *q = points+i;
        unsigned char *v = q->frame+q->key+4;
        q->start = wal_clock();
        read_at(store,v,q->len+4,q->pos);
        q->ns = wal_clock()-q->start;
        if (unpack(v+q->len,4)!=crc32(0,v,(uInt)q->len)) _exit(2);
    }
}

static void flush_points(void) {
    if (!queued) return;
    U start = wal_clock();
    if (queued<LANES) {
        for (U i=0; i<queued; ++i) read_lane(NULL,i);
    } else dispatch_apply_f(LANES,dispatch_get_global_queue(DISPATCH_QUEUE_PRIORITY_DEFAULT,0),
                            NULL,read_lane);
    times.fetch += wal_clock()-start;
    times.parallel += queued;
    for (U i=0; i<queued; ++i) {
        Point *q = points+i;
        trace_read(q->start,q->ns,q->pos,q->len+4);
        U n = q->key+4+q->len;
        if (fwrite(q->frame,1,n,stdout)!=n) exit(7);
    }
    queued = 0;
}

U bk_point(U s, U at, U key, U pos, U n) {
    if (!parallel_points || mode!=4 || active->length || frozen || n>MAX_VALUE) return 0;
    if (key>262 || pos>committed || n+4>committed-pos) exit(2);
    Point *q = points+queued++;
    q->pos = pos;
    q->key = key;
    q->len = n;
    memcpy(q->frame,ptr(s,at,key),key);
    pack(q->frame+key,4,n);
    ++reads;
    transferred += n+4;
    if (queued==POINTS) flush_points();
    return 1;
}
