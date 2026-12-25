// Private NXA reader sockets. Only the owner touches the mutable tree.
// A miss is forwarded intact to that owner using an internal socket pair.
#include <sys/socket.h>
static pthread_mutex_t publication = PTHREAD_MUTEX_INITIALIZER;
static U published_sequence, public_pending_count;
static PublicValue public_pending[64];

static void public_stage(U id, const unsigned char *data, U bytes) {
    if (public_pending_count>64) return;
    if (public_pending_count==64) { ++public_pending_count; return; }
    PublicValue *v = public_pending+public_pending_count++;
    if (bytes>sizeof v->data) exit(2);
    v->id = id;
    v->bytes = bytes;
    if (bytes) memcpy(v->data,data,bytes);
}

static void publish_public(void) {
    pthread_mutex_lock(&publication);
    if (public_pending_count>64) {
        cache_state = BYPASS;
        free(articles);
        articles = NULL;
    } else {
        for (U i=0; i<public_pending_count; ++i) {
            PublicValue *v = public_pending+i;
            public_change(v->id,v->bytes?v->data:NULL,v->bytes);
        }
    }
    public_pending_count = 0;
    published_sequence = seq;
    visible = cache_state==COMPLETE;
    pthread_mutex_unlock(&publication);
}

#ifdef NX_QUERY_TRACE
#define TRACE_BYTES (7*sizeof(U))
#else
#define TRACE_BYTES 0
#endif
#define PREFIX_BYTES (31+TRACE_BYTES)
static U short_query(const unsigned char *q, unsigned char *out) {
    U lo = unpack(q+4,4), hi = unpack(q+8,4);
    if (q[0]!=5 || q[1] || q[2]!=1 || q[3]>96 || !lo || hi<lo || hi>2147483647)
        return 0;
    const PublicValue *rows[8];
    U count = 0, at = PREFIX_BYTES;
    pthread_mutex_lock(&publication);
    if (!visible) goto miss;
    U first = public_lower(lo);
    for (U i=first; i<articles->used; ++i) {
        const PublicValue *v = articles->values+articles->order[i];
        if (v->id>hi) break;
        if (i-first>=8) goto miss;
        if (v->data[1]<q[3]) continue;
        U j = count++;
        while (j && rows[j-1]->data[1]<v->data[1]) {
            rows[j] = rows[j-1];
            --j;
        }
        rows[j] = v;
    }
    pack(out,8,published_sequence);
    memcpy(out+8,"PGCOPY\n\377\r\n",11);
    memset(out+19,0,8);
    for (U i=0; i<count; ++i) {
        const PublicValue *v = rows[i];
        pack(out+at,2,2);
        pack(out+at+2,4,4);
        pack(out+at+6,4,v->id);
        pack(out+at+10,4,v->bytes);
        memcpy(out+at+14,v->data,v->bytes);
        at += 14+v->bytes;
    }
    pthread_mutex_unlock(&publication);
    pack(out+PREFIX_BYTES-4,4,at-PREFIX_BYTES);
    pack(out+at,2,65535);
    return at+2;
miss:
    pthread_mutex_unlock(&publication);
    return 0;
}

typedef struct { int client, proxy; } ReadSocket;
static int transfer(int fd, unsigned char *p, U n, int send_data) {
    while (n) {
        ssize_t k = send_data ? write(fd,p,n) : read(fd,p,n);
        if (k<0 && errno==EINTR) continue;
        if (k<=0) return 0;
        p += k;
        n -= k;
    }
    return 1;
}

static void *serve_reader(void *arg) {
    ReadSocket s = *(ReadSocket *)arg;
    unsigned char q[12], out[8192];
    for (;;) {
#ifdef NX_QUERY_TRACE
        U start = wal_clock();
#endif
        if (!transfer(s.client,q,1,0)) break;
#ifdef NX_QUERY_TRACE
        U accepted = wal_clock();
#endif
        if (q[0]!=5 || !transfer(s.client,q+1,11,0)) break;
        U size = short_query(q,out);
        if (size) {
#ifdef NX_QUERY_TRACE
            U diag[7] = {accepted,wal_clock(),0,0,0,0,start};
            memcpy(out+27,diag,sizeof diag);
#endif
            if (!transfer(s.client,out,size,1)) break;
            continue;
        }
        if (!transfer(s.proxy,q,sizeof q,1) || !transfer(s.proxy,out,PREFIX_BYTES,0)) break;
        U left = unpack(out+PREFIX_BYTES-4,4)+2;
        if (!transfer(s.client,out,PREFIX_BYTES,1)) break;
        while (left) {
            U n = left>sizeof out ? sizeof out : left;
            if (!transfer(s.proxy,out,n,0) || !transfer(s.client,out,n,1)) goto done;
            left -= n;
        }
    }
done:
    close(s.proxy);
    close(s.client);
    return NULL;
}

static void start_readers(struct pollfd *p) {
    static ReadSocket sockets[2];
    for (int i=0; i<2; ++i) {
        if (p[i+1].fd<0) continue;
        int pair[2];
        pthread_t reader;
        if (socketpair(AF_UNIX,SOCK_STREAM,0,pair)) exit(7);
        sockets[i] = (ReadSocket){p[i+1].fd,pair[0]};
        p[i+1].fd = pair[1];
        if (pthread_create(&reader,NULL,serve_reader,sockets+i) || pthread_detach(reader)) exit(7);
    }
}
