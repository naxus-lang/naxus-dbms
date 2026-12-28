// The session and its writer share at most one complete point response.
// There is only one request in flight. Never carry a slot across a fork
// of a replacement engine, a failed plan, or a change of generation.
enum { POINT_PIPE, POINT_OFFER, POINT_READING, POINT_READY };
static struct PointReply {
    _Atomic unsigned state;
    // Keep polling off the line being filled by the child.
    _Alignas(128) size_t length;
    unsigned char data[VIEW_POINT_CAP];
} *point_reply;
static int point_waiting;
static unsigned point_skip,skip_release;
static uint64_t point_started;

static void drop_point_reply(void) {
    if (point_reply) munmap(point_reply,sizeof *point_reply);
    point_reply=NULL;
    point_started=point_skip=skip_release=0;
    point_waiting=0;
}
static void open_point_reply(void) {
    void *p=mmap(NULL,sizeof *point_reply,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANON,-1,0);
    if (p==MAP_FAILED) return;
    point_reply=p;
    atomic_init(&point_reply->state,POINT_PIPE);
    if (!atomic_is_lock_free(&point_reply->state)) drop_point_reply();
}

// Child side. If the parent wins the race, output the entire reply
// on the pipe. After a successful exchange only the parent owns it.
unsigned char *sql_point_offer(void) {
    unsigned offered=POINT_OFFER;
    // Only after receiving the complete request. If the parent already
    // chose the pipe, still assemble the one response here. Publication
    // cannot change PIPE, and the next request must await that response.
    if (!point_reply) return NULL;
    if (!atomic_compare_exchange_strong(&point_reply->state,&offered,POINT_READING) &&
        offered!=POINT_PIPE) return NULL;
    return point_reply->data;
}
int sql_point_publish(size_t bytes) {
    if (!point_reply || !bytes || bytes>VIEW_POINT_CAP) _exit(7);
    point_reply->length=bytes;
    unsigned expected=POINT_READING;
    if (atomic_compare_exchange_strong(&point_reply->state,&expected,POINT_READY)) return 1;
    if (expected!=POINT_PIPE || !transfer(1,point_reply->data,bytes,1)) _exit(7);
    return 0;
}

// Parent side. The source row is still read and checked in the child.
// A timeout here only chooses the transport. Never submit a second read.
static uint64_t point_now(void) {
#ifdef __APPLE__
    return clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
#else
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC,&t)) return 0;
    return (uint64_t)t.tv_sec*1000000000+t.tv_nsec;
#endif
}
static void offer_point(void) {
    if (!point_reply) return;
    if (point_skip) { --point_skip; return; }
    point_started=point_now();
    point_waiting=1;
    atomic_store(&point_reply->state,POINT_OFFER);
}
// If the child failed to wake in time and the reply was late, let the next
// request sleep on the pipe, then test wake latency again.
static void finish_point_wait(void) {
    // The first lookup follows a freshly pinned view. A late wake
    // there does not predict the next lookup inside this transaction.
    if (point_started && (tx!=ACTIVE || visible) && point_now()-point_started>=10000)
        point_skip=1;
    point_started=0;
}
static int take_point(const unsigned char *key) {
    if (!point_waiting || !point_reply) return INTERNAL;
    point_waiting=0;
    if (expired()) return TX_TIMEOUT;
    // Budget from submission so binding and scheduling delays count.
    // The exchange below acquires the completed data.
    uint64_t start=point_started;
    // Before the first private edit the child has just revalidated
    // the files and pinned a new view. Bound this wait independently.
    int first=tx==ACTIVE && !visible;
    uint64_t wake=first ? 6000 : 4000, read_until=first ? 8250 : 6250;
    for (unsigned i=0;start && i<16384;i++) {
        unsigned phase=atomic_load_explicit(&point_reply->state,memory_order_relaxed);
        if (phase!=POINT_OFFER && phase!=POINT_READING) break;
        // Allow a little more time only if the child has the key.
        if ((i&31)==31 && point_now()-start>=(phase==POINT_READING ? read_until : wake)) break;
    }
    // Once the child has published, it cannot touch the buffer until
    // the next request. Reclaim it in the same atomic operation.
    unsigned state=atomic_exchange(&point_reply->state,POINT_PIPE);
    if (state==POINT_OFFER) return 0;
    if (state==POINT_READING) {
        // A slow value read doesn't predict a slow wake on the next key.
        point_started=0;
        return 0;
    }
    if (state!=POINT_READY) return INTERNAL;
    point_started=0;
    size_t n=point_reply->length;
    const unsigned char *p=point_reply->data;
    // Check completeness before exposing the header to the stream
    // decoder. A truncated slot has no continuation on the pipe.
    if (n<21 || n>VIEW_POINT_CAP || memcmp(p,header,19) || number(p+n-2,2)!=65535 ||
        (n!=21 && (n<40 || number(p+19,2)!=2 || number(p+21,4)!=9 ||
                   memcmp(p+25,key,9) || number(p+34,4)!=n-40))) return INTERNAL;
    memcpy(range_input,p,n);
    range_at=0;
    range_received=range_end=n;
    return 0;
}

// Only after releasing a writer pin. A slow release delivers the same
// acknowledgement by pipe. No data, stale response or commit uses this slot.
enum { PARK_WAIT=0x100, PARK_DONE };
static int share_park(unsigned char event) {
    if (event!=VIEW_PARK || !writer_view || !point_reply) return 0;
    unsigned expected=PARK_WAIT;
    return atomic_compare_exchange_strong(&point_reply->state,&expected,PARK_DONE);
}
static uint64_t offer_park(void) {
    if (!point_reply || protocol!=5 || isolated || preview_deadline ||
        writer_input<0 || point_waiting || parked_view) return 0;
    if (skip_release) { --skip_release; return 0; }
    uint64_t start=point_now();
    unsigned expected=POINT_PIPE;
    if (!start || !atomic_compare_exchange_strong(&point_reply->state,&expected,PARK_WAIT))
        return 0;
    return start;
}
static int take_park(uint64_t start) {
    for (unsigned i=0;i<16384;++i) {
        if (atomic_load_explicit(&point_reply->state,memory_order_relaxed)!=PARK_WAIT) break;
        if ((i&31)==31 && point_now()-start>=4000) break;
    }
    unsigned result=atomic_exchange(&point_reply->state,POINT_PIPE);
    if (result==PARK_DONE) return 1;
    if (result!=PARK_WAIT) return INTERNAL;
    skip_release=1;
    return 0;
}
