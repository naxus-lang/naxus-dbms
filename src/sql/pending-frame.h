// Short BEGIN, ROLLBACK and intermediate edits have no commit receipt.
// Use json-c for every client-controlled string and nested value.
// Anything outside this subset uses the complete make_success encoder.
enum { PENDING_LIMIT=1024 };
_Static_assert(PENDING_LIMIT<=MAX_FRAME,"pending response fits a frame");
struct PendingFrame {
    size_t size;
    unsigned char bytes[4+PENDING_LIMIT];
};
static int pending_part(struct PendingFrame *f,size_t *at,const char *p,size_t n) {
    if (!p || n>sizeof f->bytes-*at) return 0;
    memcpy(f->bytes+*at,p,n);
    *at+=n;
    return 1;
}
static int pending_json(struct PendingFrame *f,size_t *at,Json *value) {
    if (!value) return 0;
    size_t n=0;
    const char *p=json_object_to_json_string_length(value,JSON_C_TO_STRING_PLAIN,&n);
    return n && pending_part(f,at,p,n);
}

static int pending_generation(struct PendingFrame *f,size_t *at) {
    if (!tx_generation || tx_token!=db_token || tx_seq!=base_seq) return 0;
    // Only generation_of() owns these two immutable decimal fields.
    // The encoded copy expires with the matching BEGIN snapshot.
    static char saved[96];
    if (!tx_generation_bytes) {
        size_t n=0;
        const char *s=json_object_to_json_string_length(tx_generation,JSON_C_TO_STRING_PLAIN,&n);
        if (!s || !n || n>sizeof saved) return 0;
        memcpy(saved,s,n);
        tx_generation_bytes=n;
    }
    return pending_part(f,at,saved,tx_generation_bytes);
}
static int pending_done(struct PendingFrame *f,size_t at) {
    uint32_t length=htonl((uint32_t)(at-4));
    memcpy(f->bytes,&length,4);
    f->size=at;
    return 1;
}

// Called after the normal finish_view and deadline checks. In particular,
// acknowledge a rollback only after the worker has released its pin.
static int pending_control(struct PendingFrame *f) {
    int begin=statement==BEGIN_K && tx==ACTIVE && has_snapshot;
    int rollback=statement==ROLLBACK_K && tx==IDLE && !has_snapshot;
    if ((!begin && !rollback) || protocol!=5 || isolated || preview_deadline ||
        plan || metadata || used_index || projected || affected || !request) return 0;
    Json *id=get(request,"id");
    size_t at=4;
#define CONTROL_TEXT(s) pending_part(f,&at,s,sizeof(s)-1)
    if (!json_object_is_type(id,json_type_string) ||
        !CONTROL_TEXT("{\"v\":5,\"id\":") || !pending_json(f,&at,id) ||
        !CONTROL_TEXT(",\"ok\":true,\"command\":\"")) return 0;
    if (begin) {
        json_object_put(generation(base_seq));
        if (!CONTROL_TEXT("BEGIN\",\"generation\":") || !pending_generation(f,&at) ||
            !CONTROL_TEXT(",\"tx\":\"active\"}")) return 0;
    } else if (!CONTROL_TEXT("ROLLBACK\",\"tx\":\"idle\"}")) return 0;
#undef CONTROL_TEXT
    return pending_done(f,at);
}

static int pending_edit(struct PendingFrame *f) {
    if (protocol!=5 || tx!=ACTIVE || isolated || preview_deadline || plan || metadata || used_index ||
        (statement!=INSERT_K && statement!=UPDATE_K && statement!=DELETE_K) ||
        !tx_generation || tx_token!=db_token || tx_seq!=base_seq || affected>INT32_MAX) return 0;
    char digits[10],*end=digits+sizeof digits,*first=end;
    unsigned count=affected;
    do { *--first=(char)('0'+count%10); count/=10; } while (count);
    size_t at=4;
    const char *cmd=command(statement);
    Json *id=get(request,"id");
    if (!json_object_is_type(id,json_type_string)) return 0;
#define PENDING_TEXT(s) pending_part(f,&at,s,sizeof(s)-1)
    if (!PENDING_TEXT("{\"v\":5,\"id\":") || !pending_json(f,&at,id) ||
        !PENDING_TEXT(",\"ok\":true,\"command\":\"") || !pending_part(f,&at,cmd,strlen(cmd)) ||
        !PENDING_TEXT("\",\"affected\":") || !pending_part(f,&at,first,(size_t)(end-first))) return 0;
    if (affected) {
        if (!PENDING_TEXT(",\"outcome\":\"pending\"")) return 0;
    } else if (!PENDING_TEXT(",\"outcome\":\"unchanged\"")) return 0;
    if (!PENDING_TEXT(",\"generation\":") ||
        !pending_generation(f,&at)) return 0;
    if (projected && (!PENDING_TEXT(",\"columns\":") || !pending_json(f,&at,columns) ||
                      !PENDING_TEXT(",\"rows\":") || !pending_json(f,&at,rows))) return 0;
    if (!PENDING_TEXT(",\"tx\":\"active\"}")) return 0;
#undef PENDING_TEXT
    return pending_done(f,at);
}
