// Synchronous v5 statements. Only the caller holds this session. No process,
// transport, authentication keys or global host handlers are installed.
#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <limits.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <json-c/json.h>
#include "reply.h"
#include "../sql/state.h"
#include "../sql/storage/records.h"
enum { INVALID_HANDLE=35, INVALID_INPUT=36 };
#include "tree.h"
#include "storage.h"
#include "preview/cancel.h"
#include "cursor.h"

static uint64_t now_ms(void) {
    uint64_t ms=clock_gettime_nsec_np(CLOCK_MONOTONIC)/1000000;
#ifdef NX_EMBEDDED_TEST
    extern int host_interrupt(void);
    if (host_interrupt()==3) ms+=300001;
#endif
    return ms;
}
// Staging the tree can take time after the statement's first deadline
// check. This callback is still on the SQL caller's thread, before WAL.
int esql_log_status(void) {
#ifdef NX_EMBEDDED_TEST
    extern int host_interrupt(void);
    if (host_interrupt()==4) return TX_TIMEOUT;
#endif
    if (esql_is_preview()) return INTERNAL;
    if (expired()) return TX_TIMEOUT;
    return storage_valid() ? 0 : 7;
}

uint64_t sql_preview_plan(void) { return 0; }
#include "../sql/statement.h"

static int admit(void) {
    Json *r=success();
    int ok=fits(r);
    json_object_put(r);
    return ok;
}

static pthread_mutex_t session=PTHREAD_MUTEX_INITIALIZER;
static Word current, serial;
static _Thread_local int open_error;
enum { MAX_PARAMETERS=1024 };
typedef struct SqlCall {
    uint64_t values[MAX_PARAMETERS];
    unsigned count,used;
    unsigned char referenced[MAX_PARAMETERS];
    char text[MAX_SQL+1];
    size_t length;
    int input_error, started, opening;
    Json *answer;
} SqlCall;
// A contending call gets an immutable sentinel and never touches the session.
static SqlCall active_call, blocked;
#include "parameters.h"

SqlCall *esql_enter(void) {
    if (pthread_mutex_trylock(&session)) return &blocked;
    protocol=5;
    active_call=(SqlCall){0};
    return &active_call;
}

static void drop_catalog(void) {
    reap();
    forget_catalog_pages();
    free(pks);
    pks=NULL;
    pk_cap=pk_count=pk_at=0;
    free(startup_ids);
    free(startup_constraints);
    startup_ids=startup_constraints=NULL;
    constraint_capacity=constraint_count=0;
    for (size_t i=0;i<object_count;i++) free(objects[i].code);
    free(objects);
    objects=NULL;
    object_count=capacity=0;
    sql_reset();
}

static void discard_preview(void);

// The NativeHandle unwinds even on an early Naxus return.
void esql_leave(SqlCall *c) {
    if (c==&blocked) return;
    catalog_pages.enabled=0;
    if (c->started) { fail_tx(); release_statement(); }
    if (esql_is_preview()) { disable_cancel(); discard_preview(); }
    if (c->opening) {
        drop_catalog();
        close_storage();
    }
    reap();
    json_object_put(c->answer);
    pthread_mutex_unlock(&session);
}

uint64_t esql_new(SqlCall *c,uint64_t access,uint64_t mode) {
    if (c==&blocked || current) return BUSY;
    if (access<1 || access>3) return INVALID_INPUT;
    if (serial==UINT64_MAX) return LIMIT;
    if (c->input_error) return c->input_error;
    if (mode>SQL_PERSISTENT || ((mode==SQL_PERSISTENT)!=(c->length!=0))) return INVALID_INPUT;
    c->opening=1;
    int error=open_storage((unsigned)mode,c->text,(int)access);
    if (error) return error;
    role=(int)access;
    tx=IDLE;
    query_deadline=(QueryDeadline){0};
    return 0;
}

uint64_t esql_opened(SqlCall *c,uint64_t status) {
    if (!status) status=confirm_storage();
    open_error=(int)status;
    if (status) return 0;
    c->opening=0;
    return current=++serial;
}
uint64_t esql_open_error(void) { return open_error; }

uint64_t esql_close(uint64_t id) {
    if (pthread_mutex_trylock(&session)) return BUSY;
    int status=INVALID_HANDLE;
    if (id && current==id) {
        current=0;
        drop_catalog();
        status=close_storage() ? INTERNAL : 0;
    }
    pthread_mutex_unlock(&session);
    return status;
}

// A caller may hand off a populated DB with fewer privileges. No
// privilege change can cross an open transaction or elevate the session.
uint64_t esql_restrict(uint64_t id,uint64_t access) {
    if (pthread_mutex_trylock(&session)) return BUSY;
    int status=0;
    if (!id || id!=current) status=INVALID_HANDLE;
    else if (storage.uncertain) status=UNKNOWN;
    else if (access<1 || access>3) status=INVALID_INPUT;
    else if (tx!=IDLE) status=tx==ACTIVE ? NESTED : ABORTED;
    else if (access>(uint64_t)role) status=DENIED;
    else role=(int)access;
    pthread_mutex_unlock(&session);
    return status;
}

// The fixed SDK passes Unicode scalars. Preserve offsets in UTF-8 bytes
// and reject an embedded NUL before the scanner can see a shorter statement.
uint64_t esql_put(SqlCall *c,uint64_t ch) {
    if (c==&blocked) return BUSY;
    if (!ch || ch>0x10ffff || (ch>=0xd800 && ch<=0xdfff)) {
        return c->input_error=INVALID_INPUT;
    }
    size_t more=ch<128 ? 0 : ch<2048 ? 1 : ch<65536 ? 2 : 3;
    if (c->length+more+1>MAX_SQL) return c->input_error=LIMIT;
    const unsigned char prefix[]={0,192,224,240};
    c->text[c->length++]=(char)(prefix[more] | (ch>>(6*more)));
    while (more) {
        --more;
        c->text[c->length++]=(char)(128|((ch>>(6*more))&63));
    }
    c->text[c->length]=0;
    return 0;
}

uint64_t esql_start(SqlCall *c,uint64_t id,uint64_t kind,uint64_t mask) {
    if (c==&blocked) return BUSY;
    if (!id || current!=id) return INVALID_HANDLE;
    if (storage.uncertain) return UNKNOWN;
    if (!storage_valid()) return INTERNAL;
    if (esql_is_preview()) {
        ++script_number;
        memset(assignments,0,sizeof assignments);
        if (poll_client()) return CANCELLED;
    }
    if (c->input_error) return c->input_error;
    int inspect=0;
    if (kind!=3 && mask) return INVALID_INPUT;
    sections=0;
    if (kind && (c->count || (kind!=3 && c->length))) return INVALID_INPUT;
    if (kind==1) inspect=LIST_K;
    else if (kind==2) inspect=INDEXES_K;
    else if (kind==3) {
        if (!mask || mask>(COLUMNS|CONSTRAINTS|INDEXES|DEPENDENCIES)) return INVALID_INPUT;
        sections=(int)mask;
        struct scanner p={.s=c->text};
        if (lex(&p)!=IDENT || p.start || c->text[p.at]) return INVALID_INPUT;
        inspect=DESCRIBE_K;
    } else if (kind || !valid_parameters(c)) return INVALID_INPUT;
    request=json_object_new_object();
    start_statement(c->text,inspect,c->text);
    begin_catalog_read();
    c->started=1;
    if (esql_is_preview() && (statement==BEGIN_K || statement==ROLLBACK_K ||
                              statement==COMMIT_K)) return 2;
    if (expired() && statement!=ROLLBACK_K) return TX_TIMEOUT;
    return 0;
}

uint64_t esql_finish(SqlCall *c,uint64_t code) {
    if (c==&blocked) return BUSY;
    if (!c->started) {
        if (code==UNKNOWN) {
            c->answer=response(NULL,"OUTCOME_UNKNOWN");
            put(c->answer,"outcome",str("unknown"));
            return code;
        }
        c->answer=response(NULL,code==INVALID_HANDLE ? "INVALID_HANDLE" :
                            code==INTERNAL ? "INTERNAL_ERROR" :
                            code==4 ? "NUMERIC_OUT_OF_RANGE" :
                            code==LIMIT ? "LIMIT_EXCEEDED" : "INVALID_INPUT");
        if (code!=INVALID_HANDLE) {
            fail_tx();
            put(c->answer,"tx",str(tx_name()));
        }
        return code;
    }
    c->answer=finish_statement(&code,NULL);
    if (code==UNKNOWN && !esql_is_preview()) storage.uncertain=1;
    c->started=0;
    return code;
}

const char *esql_json(SqlCall *c) {
    if (c==&blocked) return "{\"v\":5,\"ok\":false,\"error\":{\"code\":\"BUSY\",\"retryable\":false}}";
    return json_object_to_json_string_ext(c->answer,JSON_C_TO_STRING_PLAIN);
}

#include "preview/run.h"
