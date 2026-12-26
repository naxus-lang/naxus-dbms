// execution protects both handles and their pending changes. It is released
// between API calls. Only the directory lock spans the user's transaction.
enum { KV_ABORTED=12 };
static _Thread_local U begin_error;

static Handle *owner(U id) {
    if (id) for (Handle *h=handles;h;h=h->next) if (h->tx.id==id) return h;
    return NULL;
}

static void clear_tx(Pending *tx) {
    free(tx->data);
    *tx=(Pending){0};
}

static U reject(Handle *h,U error) {
    if (h) {
        if (h->tx.failed) return KV_ABORTED;
        h->tx.failed=1;
        discard_preview(&h->db->preview);
        trim_arenas(h->db);
    }
    return error;
}

// Invalid arguments are detected before dispatch by the Naxus facade.
// They must also prevent a later commit of the preceding operations.
U kv_invalid(U id) {
    pthread_mutex_lock(&execution);
    Handle *h=owner(id);
    U status=reject(h,2);
    pthread_mutex_unlock(&execution);
    return status;
}

U kv_begin(U id) {
    pthread_mutex_lock(&execution);
    Handle *h=lookup(id);
    begin_error=!h ? 2 : h->uncertain ? 8 : h->tx.id ? 9 : next_id==UINT64_MAX ? 6 : 0;
    if (begin_error) {
        pthread_mutex_unlock(&execution);
        return begin_error;
    }
    start_call(h->fd,h->db);
    call.tx=&h->tx;
    return 0;
}

U kv_begun(U code) {
    begin_error=end_call((int)code);
    Pending *tx=call.tx;
    if (!begin_error) {
        tx->id=++next_id;
        tx->token=token;
        tx->seq=seq;
    }
    U id=tx->id;
    pthread_mutex_unlock(&execution);
    return id;
}

U kv_begin_error(void) { return begin_error; }

U kv_rollback(U id) {
    pthread_mutex_lock(&execution);
    Handle *h=owner(id);
    U status=h ? 0 : 2;
    if (h) {
        discard_preview(&h->db->preview);
        trim_arenas(h->db);
        clear_tx(&h->tx);
    }
    pthread_mutex_unlock(&execution);
    return status;
}

U kv_commit(U id) {
    pthread_mutex_lock(&execution);
    Handle *h=owner(id);
    U error=!h ? 2 : h->tx.failed ? KV_ABORTED : 0;
    if (error) {
        pthread_mutex_unlock(&execution);
        return error;
    }
    start_call(h->fd,h->db);
    call.tx=&h->tx;
    call.commit=1;
    return 0;
}

// Store exactly the body consumed by begin_group. No borrowed app buffers
// survive a call. Failed groups are rollback-only.
static U append_change(Pending *tx,U op) {
    size_t at=tx->count ? tx->bytes : 4;
    size_t n=at+5+call.bytes;
    if (tx->count>=TX_MAX || n>WIRE) return 6;
    if (n>tx->capacity) {
        size_t next=tx->capacity ? 2*tx->capacity : 256;
        if (next<n) next=n;
        if (next>WIRE) next=WIRE;
        unsigned char *data=realloc(tx->data,next);
        if (!data) return 7;
        tx->data=data;
        tx->capacity=next;
    }
    unsigned char *p=tx->data;
    tx->bytes=n;
    pack(p,4,++tx->count);
    p[at]=(unsigned char)op;
    pack(p+at+1,4,call.bytes);
    memcpy(p+at+5,call.request,call.bytes);
    return 0;
}
