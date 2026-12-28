#include "catalog/codec.h"
#include "catalog/objects.h"
#include "select/sources.h"
#include "index/keys.h"
#include "inspect/metadata.h"
#include "alter-table/layout.h"
#include "select/workspace.h"
#include "select/output.h"
#include "select/explain.h"

#ifdef NX_SQL
// A reference to a read-only JSON value, never a source of visibility.
static Json *tx_generation;
static size_t tx_generation_bytes;
static Word tx_token,tx_seq;
static void drop_tx_generation(void) {
    json_object_put(tx_generation);
    tx_generation=NULL;
    tx_generation_bytes=0;
}
#endif
uint64_t sql_tx(void) { return tx; }
void sql_begin(void) {
    tx=ACTIVE;
    tx_protocol=protocol;
    deadline=now_ms()+300000;
#ifdef NX_FAULTS
    if (getenv("NX_SQL_SHORT_TX")) deadline=now_ms()+500;
#endif
}
void sql_reset(void) {
#ifdef NX_SQL
    drop_tx_generation();
#endif
    tx=IDLE;
    clear_changes();
}
void sql_require(uint64_t access) { if (access>required_role) required_role=access; }
uint64_t sql_required(void) { return required_role; }
static const char *tx_name(void) {
    return tx==ACTIVE ? "active" : tx==FAILED ? "failed" : "idle";
}
static void fail_tx(void) {
    if (tx==ACTIVE) {
        tx=FAILED;
#ifdef NX_SQL
        drop_tx_generation();
#endif
        clear_changes();
        reap();
    }
}

uint64_t sql_access(void) { return role; }
uint64_t sql_version(void) { return protocol; }
void sql_column(uint64_t biased) {
    if (!row) {
        row=json_object_new_array();
        add(rows,row);
    }
    const char *name=labels[json_object_array_length(row)];
    column(*name ? name : "?column?","INTEGER");
    add(row,json_object_new_int64((int64_t)biased-2147483648LL));
}

static Json *generation_number(Word value) {
    // Generation fields are unsigned decimal strings, including 0.
    char digits[20], *end=digits+sizeof digits, *p=end;
    do { *--p=(char)('0'+value%10); value/=10; } while (value);
    return json_object_new_string_len(p,(int)(end-p));
}

static Json *generation_of(Word token, Word seq) {
    Json *g=json_object_new_object();
    if (!g) return NULL;
    put_new(g,"token",generation_number(token));
    put_new(g,"seq",generation_number(seq));
    return g;
}
static Json *generation(Word seq) {
#ifdef NX_SQL
    // BEGIN acquired the pin. Only reuse its formatting in this transaction.
    // A commit receipt always constructs its own before/after values.
    if (tx==ACTIVE && protocol==5 && statement!=COMMIT_K && !isolated && !preview_deadline) {
        if (statement==BEGIN_K && !tx_generation) {
            Json *g=generation_of(db_token,seq);
            // Never carry a partially built value into the next statement.
            if (!g || !get(g,"token") || !get(g,"seq")) {
                json_object_put(g);
                return generation_of(db_token,seq);
            }
            tx_generation=g;
            tx_token=db_token;
            tx_seq=seq;
        }
        if (tx_generation && tx_token==db_token && tx_seq==seq)
            return json_object_get(tx_generation);
    }
#endif
    return generation_of(db_token,seq);
}
static const char *command(int kind) {
    switch (kind) {
        case EXPLAIN_K: return "EXPLAIN";
        case ALTER_K: return "ALTER TABLE";
        case DROP_K: return "DROP TABLE";
        case CREATE_INDEX_K: return "CREATE INDEX";
        case DROP_INDEX_K: return "DROP INDEX";
        case CREATE_K: return "CREATE TABLE";
        case INSERT_K: return "INSERT";
        case UPDATE_K: return "UPDATE";
        case DELETE_K: return "DELETE";
        case BEGIN_K: return "BEGIN";
        case COMMIT_K: return "COMMIT";
        case ROLLBACK_K: return "ROLLBACK";
        default: return NULL;
    }
}
static int ddl(int kind) {
    return kind==CREATE_K || kind==ALTER_K || kind==DROP_K ||
           kind==CREATE_INDEX_K || kind==DROP_INDEX_K;
}
static int mutating(int kind) {
    return kind==INSERT_K || ddl(kind) || kind==UPDATE_K || kind==DELETE_K;
}

static Json *make_success(int include_generation) {
    // A successful v5 request owns a previously validated string.
    // Keep an independent reference across statement release.
#ifdef NX_SQL
    Json *r=protocol==5 ? response_value(json_object_get(get(request,"id")),NULL)
                        : response(string_field(request,"id"),NULL);
#else
    Json *r=response(string_field(request,"id"),NULL);
#endif
    const char *cmd=command(statement);
    int commit=statement==COMMIT_K;
    if (cmd) put_new(r,"command",str(cmd));
    if (metadata) put_new(r,"metadata",json_object_get(metadata));
    if (plan) put_new(r,"plan",json_object_get(plan));
    if (used_index) put_new(r,"indexId",json_object_new_int64(used_index));
    if (mutating(statement) || commit) {
        int changed=commit ? operations!=0 : ddl(statement) || affected;
        int pending=tx==ACTIVE && !commit;
        if (!commit && !ddl(statement)) put_new(r,"affected",json_object_new_int(affected));
        if (protocol>=3) put_new(r,"outcome",str(!changed ? "unchanged" : pending ? "pending" : "committed"));
        if (!pending) put_new(r,"before",generation(base_seq));
        put_new(r,"generation",generation(base_seq+(changed && !pending)));
    } else if (include_generation || tx==ACTIVE) {
        put_new(r,"generation",generation(base_seq));
    }
    if (!cmd || projected) {
        put_new(r,"columns",json_object_get(columns));
        put_new(r,"rows",json_object_get(rows));
    }
    put_new(r,"tx",str(commit ? "idle" : tx_name()));
    return r;
}
static Json *success(void) { return make_success(has_snapshot); }
#ifdef NX_SQL
// The worker is revalidating this generation while we build the envelope.
// This is not a receipt. The rows are still being populated and encoding
// is forbidden until the normal generation, unpin and deadline checks.
static Json *range_reply;
static Word reply_token,reply_seq;
static unsigned reply_index;
static void prepare_range_reply(void) {
    if (!request || !rows || !columns || range_reply || has_snapshot || isolated ||
        preview_deadline || protocol!=5 || statement!=SELECT_K || tx!=IDLE ||
        writer_view || !reusable_view || metadata || plan) return;
    if (used_index && (ahead.phase!=RANGE_PROPOSED || ahead.length!=INDEX_FRAME ||
        number(ahead.frame+INDEX_LOW-5,4)!=used_index)) return;
    reply_index=used_index;
    reply_token=db_token;
    reply_seq=base_seq;
    // Bounds and requested slots are already fixed. A variable-width row
    // still goes through the decoder. No input bytes are consumed here.
    int single=!used_index && !joining_point();
    if (single && !full_row.bytes) (void)prepare_full_row();
    size_t count=json_object_array_length(columns);
    if (!row && count && count<=128 && !json_object_array_length(rows)) {
        row=json_object_new_array_ext((int)count);
        typed_bytes=2;
        // A narrow single-table scan has at most one row per key. Bound
        // speculation even for sparse ranges. On failure allocate on use.
        if (row && single && range_lo_at && !nacc && !nkeys && count<=8) {
            Word width=number(upper+5,4)-number(lower+5,4);
            if (width<=sizeof range_arrays/sizeof *range_arrays) {
                while (range_count<width) {
                    Json *next=json_object_new_array_ext((int)count);
                    if (!next) break;
                    range_arrays[range_count++]=next;
                }
            }
        }
    }
    range_reply=make_success(1);
}
#endif
// json-c owns the encoded bytes until the next encoding or release of
// this response. Keep them together with their owner through the send.
typedef struct {
    Json *owner;
    const char *body;
    size_t length;
} Receipt;
#ifdef NX_SQL
// A writer may send the preflight response only after confirmation.
static Receipt admitted;
#endif
static int checked_frame(Json *r,Receipt *keep) {
    size_t n=0;
    const char *data=json_object_to_json_string_length(r,JSON_C_TO_STRING_PLAIN,&n);
    if (!data || !n || n>MAX_FRAME) return 0;
    if (keep) *keep=(Receipt){r,data,n};
    return 1;
}
static int fits(Json *r) { return checked_frame(r,NULL); }

static void prepare_statement(const char *sql, int inspect, const char *table) {
    row=NULL;
    if (tx==IDLE) clear_changes();
    diagnosis=SIZE_MAX;
    label=has_snapshot=affected=0;
    name_count=field_count=projected=0;
    result_bytes=0;
#ifdef NX_SQL
    range_lo_at=range_hi_at=0;
    uncached_input=0;
#endif
    added=removed=used_index=0;
    // v5 resolves aliases from the expression tree. Older protocols use
    // scanner labels and must clear them even after a protocol switch.
    if (protocol<5) memset(labels,0,sizeof labels);
    scan=(struct scanner){.s=inspect ? (table ? table : "") : sql,.kind=inspect};
    if (!inspect) sql_advance();
    statement=command_kind(scan);
    if (protocol==5 && tx==IDLE && (statement==SELECT_K || statement==EXPLAIN_K)) {
        int local_read=0;
#ifdef NX_SQL
        local_read=statement==SELECT_K && !isolated && !preview_deadline;
#endif
        query_deadline=start_query_deadline(local_read);
    }
}

static void statement_output(void) {
    columns=json_object_new_array();
    rows=json_object_new_array();
}
static void start_statement(const char *sql, int inspect, const char *table) {
    statement_output();
    prepare_statement(sql,inspect,table);
}

static void release_statement(void) {
#ifdef NX_SQL
    while (range_count) json_object_put(range_arrays[--range_count]);
    json_object_put(range_reply);
    range_reply=NULL;
#endif
    if (protocol==5 && row) json_object_put(row);
    query_deadline=(QueryDeadline){0};
    if (protocol==5 && statement==SELECT_K) {
        free(pks);
        pks=NULL;
        pk_cap=pk_count=pk_at=0;
#ifdef NX_SQL
        park_after_index=0;
#endif
    }
    reset_buffers();
    close_query();
    json_object_put(metadata);
    metadata=NULL;
    json_object_put(columns);
    json_object_put(rows);
    json_object_put(request);
    request=columns=rows=row=NULL;
}

struct PendingFrame;
#ifdef NX_SQL
#include "pending-frame.h"
#endif
static Json *build_response(uint64_t *status,Receipt *read_reply,struct PendingFrame *pending) {
#ifndef NX_SQL
    (void)pending;
#endif
    uint64_t code=*status;
    static const char *errors[]={NULL,"SYNTAX_ERROR","UNSUPPORTED","LIMIT_EXCEEDED",
        "NUMERIC_OUT_OF_RANGE","DIVISION_BY_ZERO","INTERNAL_ERROR","GENERATION_CONFLICT",
        "BUSY","OUTCOME_UNKNOWN","DUPLICATE_KEY","UNKNOWN_TABLE","DUPLICATE_TABLE",
        "UNKNOWN_COLUMN","DUPLICATE_COLUMN","NOT_NULL","PERMISSION_DENIED",
        "INVALID_DEFINITION","COLUMN_COUNT_MISMATCH","CANCELLED",
        "NO_TRANSACTION","TRANSACTION_ACTIVE","TRANSACTION_ABORTED","TRANSACTION_TIMEOUT",
        "CHECK_FAILED","FOREIGN_KEY","DEPENDENT_OBJECTS","DUPLICATE_INDEX","UNKNOWN_INDEX",
        "DUPLICATE_CONSTRAINT","UNKNOWN_CONSTRAINT","AMBIGUOUS_COLUMN","TYPE_ERROR","GROUPING_ERROR","DUPLICATE_ALIAS"};
    int committing=statement==COMMIT_K;
    int can_publish=committing || (tx==IDLE && mutating(statement));
#ifdef NX_SQL
    if (code && code!=INTERNAL && code!=CANCELLED && code!=TX_TIMEOUT) {
        int error=check_failed_range();
        if (error) code=error;
    }
    // An active transaction keeps its pin across statements. Reject any
    // unconsumed point just as finish_view does for an idle reader.
    if (tx==ACTIVE && ahead.phase==RANGE_SENT && !code) code=INTERNAL;
    if (tx!=ACTIVE && finish_view(code) && !code) code=INTERNAL;
#else
    if (tx!=ACTIVE && reap() && !code) code=INTERNAL;
#endif
    if (!code && !committing && expired()) code=TX_TIMEOUT;
    if (code>=sizeof errors/sizeof *errors) code=INTERNAL;
    if (scan.kind==TOO_LONG && (code==1 || code==2)) code=LIMIT;
    Json *r=NULL;
#ifdef NX_SQL
    // A promoted v5 writer has already checked this exact result against
    // the frame limit. Discard it even on a lost or partial confirmation.
    if (admitted.owner) {
        Json *owner=admitted.owner;
        admitted=(Receipt){0};
        if (code) json_object_put(owner);
        else r=owner;
    }
#endif
    if (!code && !r) {
#ifdef NX_SQL
        // A completed pending frame belongs to sql_finish until the
        // synchronous send. COMMIT and error results always own JSON.
        if (pending && (statement==BEGIN_K || statement==ROLLBACK_K
                        ? pending_control(pending) : pending_edit(pending))) return NULL;
        if (range_reply && has_snapshot && parked_view && reusable_view &&
            reply_token==db_token && reply_seq==base_seq && reply_index==used_index && !metadata && !plan) {
            r=range_reply;
            range_reply=NULL;
        } else
#endif
            r=success();
        if (!checked_frame(r,read_reply)) {
            json_object_put(r);
            code=can_publish && operations ? UNKNOWN : LIMIT;
        }
    }
    if (!code && committing) sql_reset();
    if (code) {
        fail_tx();
        r=response(string_field(request,"id"),errors[code]);
        if (protocol==5 && diagnosis!=SIZE_MAX) put(get(r,"error"),"byteOffset",json_object_new_int64(diagnosis));
        else if (code<=3 && !has_snapshot) put(get(r,"error"),"byteOffset",json_object_new_int64(scan.start));
        if (protocol>=3 && code!=UNKNOWN) put(r,"tx",str(tx_name()));
        if (mutating(statement) || committing) put(r,"outcome",str(code==UNKNOWN ? "unknown" : "not_committed"));
    }
    *status=code;
    return r;
}

static Json *finish_statement(uint64_t *status,Receipt *read_reply) {
    Json *r=build_response(status,read_reply,NULL);
    release_statement();
    return r;
}
