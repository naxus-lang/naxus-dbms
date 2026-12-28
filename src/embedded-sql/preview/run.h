// One private transaction over the pinned root. No worker, branch files,
// WAL admission, commit or promotion. Reuse the server's logical diff.
#include "../../sql/preview/diff.h"
#include "../../sql/preview/samples.h"
#include "../../sql/preview/details.h"

enum { MAX_STEPS=64, MAX_PREVIEW_MS=300000, SUMMARY_BYTES=1024 };
static Json *results;
static size_t result_size;

static void discard_preview(void) {
    json_object_put(results);
    results=NULL;
    release_originals(originals,distinct_keys);
    originals=NULL;
    distinct_keys=diff_bytes=0;
    free(origins);
    origins=NULL;
    origin_capacity=origin_count=script_number=0;
    want_details=diff_requested=0;
    drop_catalog();
    preview_deadline=0;
}

static int reject_preview(SqlCall *c,int code,const char *error) {
    c->answer=response(NULL,error);
    if (code==UNKNOWN) put(c->answer,"outcome",str("unknown"));
    else if (code!=INVALID_HANDLE) put(c->answer,"tx",str(tx_name()));
    return code;
}

uint64_t esql_preview_begin(SqlCall *c,uint64_t id,uint64_t count,uint64_t ms) {
    if (c==&blocked) return BUSY;
    if (!id || id!=current) return reject_preview(c,INVALID_HANDLE,"INVALID_HANDLE");
    if (storage.uncertain) return reject_preview(c,UNKNOWN,"OUTCOME_UNKNOWN");
    if (tx==ACTIVE) return reject_preview(c,NESTED,"TRANSACTION_ACTIVE");
    if (tx==FAILED) return reject_preview(c,ABORTED,"TRANSACTION_ABORTED");
    if (!count || !ms || ms>MAX_PREVIEW_MS) return reject_preview(c,INVALID_INPUT,"INVALID_INPUT");
    if (count>MAX_STEPS || ticket==UINT64_MAX) return reject_preview(c,LIMIT,"LIMIT_EXCEEDED");
    if (!storage_valid()) return reject_preview(c,INTERNAL,"INTERNAL_ERROR");

    // Pin in O(1). The ordinary binder loads catalog records as needed.
    esql_tree_version(&db_token,&base_seq);
    clear_changes();
    sql_begin();
    preview_deadline=now_ms()+ms;
    diff_requested=want_details=1;
    results=json_object_new_array();
    result_size=0;
    enable_cancel(id);
    PREVIEW_POINT("begin");
    return 0;
}

uint64_t esql_preview_step(SqlCall *c,uint64_t status) {
    if (c==&blocked) return BUSY;
    if (!esql_is_preview()) return INTERNAL;
    int code=esql_finish(c,status);
    if (code) return code;
    if (tx!=ACTIVE) return INTERNAL;
    Json *r=c->answer;
    c->answer=NULL;
    // The outer reply owns the generation and final disposition. A
    // successful step is visible only to subsequent steps in this call.
    json_object_object_del(r,"tx");
    json_object_object_del(r,"outcome");
    json_object_object_del(r,"generation");
    ident(r,"statement",script_number);
    add(results,r);
    result_size+=wire_bytes(r)+1;
    if (result_size>MAX_FRAME-SUMMARY_BYTES) return LIMIT;
    c->text[0]=0;
    c->length=0;
    PREVIEW_POINT("step");
    return sql_poll_query();
}

static int preview_summary(SqlCall *c) {
    PREVIEW_POINT("diff");
    int rc=preview_changes();
    if (rc) return rc;
    PREVIEW_POINT("details");
    Json *details=NULL;
    rc=build_details(&details,MAX_FRAME-SUMMARY_BYTES-result_size);
    if (rc) return rc;
    c->answer=response(NULL,NULL);
    put(c->answer,"results",json_object_get(results));
    put(c->answer,"diff",preview_diff());
    put(c->answer,"details",details);
    return 0;
}

static void disposition(Json *r) {
    put(r,"mode",str("preview"));
    put(r,"outcome",str("discarded"));
    put(r,"tx",str("idle"));
    put(r,"generation",generation(base_seq));
}

uint64_t esql_preview_end(SqlCall *c,uint64_t status) {
    if (c==&blocked) return BUSY;
    if (!esql_is_preview()) return status; // rejected before taking ownership
    int code=(int)status;
    if (!code && c->used!=c->count) code=reject_preview(c,INVALID_INPUT,"INVALID_INPUT");
    if (!code) code=preview_summary(c);
    if (!code) {
        disposition(c->answer);
        if (!fits(c->answer)) code=LIMIT;
    }
    PREVIEW_POINT("finish");
    if (!storage_valid()) code=INTERNAL;
    if (expired()) code=TX_TIMEOUT;
    // Close the cancellation window before publishing either answer.
    if (disable_cancel()) code=CANCELLED;
    if (code) {
        Json *error=c->answer ? get(c->answer,"error") : NULL;
        if (code==UNKNOWN) code=INTERNAL; // publication is unreachable
        if (!error || code==TX_TIMEOUT || code==CANCELLED || code==INTERNAL) {
            json_object_put(c->answer);
            c->answer=response(NULL,code==TX_TIMEOUT ? "TRANSACTION_TIMEOUT" :
                               code==CANCELLED ? "CANCELLED" :
                               code==LIMIT ? "LIMIT_EXCEEDED" : "INTERNAL_ERROR");
        }
        if (status && script_number) ident(get(c->answer,"error"),"statement",script_number);
        disposition(c->answer);
    }
    discard_preview();
    return code;
}
