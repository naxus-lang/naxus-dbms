// One local SQL session per worker. Storage runs in disposable engine children.
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#include <json-c/json.h>
#include "naxus_string.h"
#include "scanner.h"


extern const NaxusString *nx_process_arg(int64_t);
typedef struct json_object Json;
#define put json_object_object_add
#define get json_object_object_get
#define str json_object_new_string
#define add json_object_array_add
#define item json_object_array_get_idx
enum { MAX_SQL=8192, MAX_FRAME=65536, KEY=32 };
static int channel=-1, role, statement, has_snapshot;
static int enabled[3]={1,0,0};
static unsigned char secret[3][KEY];
static Json *request, *columns, *row, *rows;

enum { IDLE, ACTIVE, FAILED };
static int tx,tx_protocol;
static uint64_t deadline, query_deadline, preview_deadline;

static uint64_t now_ms(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC,&t)) _exit(7);
    return (uint64_t)t.tv_sec*1000+t.tv_nsec/1000000;
}
static int expired(void) {
    if (preview_deadline && now_ms()>=preview_deadline) return 1;
    return tx==ACTIVE ? now_ms()>=deadline : query_deadline && now_ms()>=query_deadline;
}
static int transfer(int fd, void *buf, size_t n, int writing) {
    unsigned char *p=buf;
    while (n) {
        if (fd==channel && (tx==ACTIVE || preview_deadline)) {
            uint64_t now=now_ms(), until=preview_deadline ? preview_deadline : deadline;
            if (now>=until) return 0;
            int ms=until-now>60000 ? 60000 : (int)(until-now);
            struct pollfd ready={fd,writing ? POLLOUT : POLLIN,0};
            int count=poll(&ready,1,ms);
            if (count<0 && errno==EINTR) continue;
            if (count<=0) return 0;
        }
        ssize_t r;
        if (fd==channel && preview_deadline) {
            r=writing ? send(fd,p,n,MSG_DONTWAIT) : recv(fd,p,n,MSG_DONTWAIT);
            if (r<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) continue;
        } else r=writing ? write(fd,p,n) : read(fd,p,n);
        if (r<0 && errno==EINTR) continue;
        if (r<=0) return 0;
        p+=r;
        n-=r;
    }
    return 1;
}

static int send_json(Json *obj) {
    const char *data=json_object_to_json_string_ext(obj,JSON_C_TO_STRING_PLAIN);
    uint32_t n=strlen(data), h=htonl(n);
    return n<=MAX_FRAME && transfer(channel,&h,4,1) && transfer(channel,(void *)data,n,1);
}

static Json *receive_json(void) {
    uint32_t h;
    char data[MAX_FRAME+1];
    if (!transfer(channel,&h,4,0)) return NULL;
    uint32_t n=ntohl(h);
    if (!n || n>MAX_FRAME || !transfer(channel,data,n,0) || memchr(data,0,n)) return NULL;
    data[n]=0;
    struct json_tokener *t=json_tokener_new_ex(12);
    json_tokener_set_flags(t,JSON_TOKENER_STRICT|JSON_TOKENER_VALIDATE_UTF8);
    Json *obj=json_tokener_parse_ex(t,data,n+1);
    json_tokener_free(t);
    if (!json_object_is_type(obj,json_type_object)) {
        json_object_put(obj);
        return NULL;
    }
    return obj;
}

static const char *string_field(Json *obj, const char *key) {
    Json *v=get(obj,key);
    if (!json_object_is_type(v,json_type_string)) return NULL;
    const char *s=json_object_get_string(v);
    return strlen(s)==(size_t)json_object_get_string_len(v) ? s : NULL;
}

static Json *response(const char *id, const char *code) {
    Json *r=json_object_new_object();
    put(r,"v",json_object_new_int(protocol));
    if (id) put(r,"id",str(id));
    put(r,"ok",json_object_new_boolean(!code));
    if (code) {
        Json *e=json_object_new_object();
        put(e,"code",str(code));
        put(e,"retryable",json_object_new_boolean(!strcmp(code,"TRANSPORT_ERROR")));
        put(r,"error",e);
    }
    return r;
}

static int reply(Json *r) {
    int ok=send_json(r);
    json_object_put(r);
    return ok;
}

#include "preview/limits.h"
#include "storage/bridge.h"
#include "catalog/codec.h"
#include "catalog/objects.h"
#include "select/sources.h"
#include "index/keys.h"
#include "inspect/metadata.h"
#include "migrate/copy.h"
#include "storage/branch.h"
#include "alter-table/layout.h"
#include "select/workspace.h"
#include "select/output.h"
#include "select/explain.h"

uint64_t sql_start_error(uint64_t error) {
    reap();
    fprintf(stderr,"%s\n",error==BUSY ? "BUSY" : "STORAGE_ERROR");
    return 1;
}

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

static Json *generation_of(Word token, Word seq) {
    char t[24],s[24];
    snprintf(t,sizeof t,"%llu",token);
    snprintf(s,sizeof s,"%llu",seq);
    Json *g=json_object_new_object();
    put(g,"token",str(t));
    put(g,"seq",str(s));
    return g;
}
static Json *generation(Word seq) { return generation_of(db_token,seq); }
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

static Json *success(void) {
    Json *r=response(string_field(request,"id"),NULL);
    const char *cmd=command(statement);
    int commit=statement==COMMIT_K;
    if (cmd) put(r,"command",str(cmd));
    if (metadata) put(r,"metadata",json_object_get(metadata));
    if (plan) put(r,"plan",json_object_get(plan));
    if (used_index) put(r,"indexId",json_object_new_int64(used_index));
    if (mutating(statement) || commit) {
        int changed=commit ? operations!=0 : ddl(statement) || affected;
        int pending=tx==ACTIVE && !commit;
        if (!commit && !ddl(statement)) put(r,"affected",json_object_new_int(affected));
        if (protocol>=3) put(r,"outcome",str(!changed ? "unchanged" : pending ? "pending" : "committed"));
        if (!pending) put(r,"before",generation(base_seq));
        put(r,"generation",generation(base_seq+(changed && !pending)));
    } else if (has_snapshot || tx==ACTIVE) {
        put(r,"generation",generation(base_seq));
    }
    if (!cmd || projected) {
        put(r,"columns",json_object_get(columns));
        put(r,"rows",json_object_get(rows));
    }
    put(r,"tx",str(commit ? "idle" : tx_name()));
    return r;
}
static int fits(Json *r) {
    return strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN))<=MAX_FRAME;
}
#include "preview/script.h"
#include "preview/diff.h"
#include "preview/samples.h"
#include "preview/compare.h"
#include "preview/details.h"
#include "preview/server.h"

static int admit(void) {
    Json *r=success();
    int ok=preview.started ? preview.result_bytes+preview_size(r)<=RESULT_BYTES : fits(r);
    json_object_put(r);
    return ok;
}

uint64_t sql_next(void) {
    while ((request=preview.started ? preview_request() : receive_json())) {
#ifdef NX_FAULTS
        if (test_branch_request()) continue;
#endif
        const char *id=string_field(request,"id"), *op=string_field(request,"op");
        const char *sql=string_field(request,"sql"), *table=string_field(request,"table");
        Json *v=get(request,"v");
        int fields_in_request=json_object_object_length(request);
        int inspect=0;
        sections=15;
        const char *error=NULL;
        int64_t version_number=json_object_get_int64(v);
        if (version_number==6 && json_object_is_type(v,json_type_int) && format==2 &&
            op && !strcmp(op,"preview")) {
            if (tx==IDLE) {
                start_preview(id);
                continue;
            }
            fail_tx();
            protocol=6;
            Json *r=response(id && strlen(id)<=64 ? id : NULL,"TRANSACTION_ACTIVE");
            put(r,"sandbox",json_object_new_boolean(1));
            put(r,"completedStatements",json_object_new_int(0));
            put(r,"confirmedCommits",json_object_new_int(0));
            put(r,"tx",str(tx_name()));
            json_object_put(request);
            if (!reply(r)) break;
            continue;
        }
        protocol=version_number==5 && format==2 ? 5 : version_number==4 && format==2 ? 4 : version_number==3 ? 3 : version_number==2 ? 2 : 1;
        if (!id || !*id || strlen(id)>64 || !op || !json_object_is_type(v,json_type_int))
            error="INVALID_INPUT";
        else if (version_number!=protocol || (tx!=IDLE && protocol!=tx_protocol)) error="UNSUPPORTED";
        else if (!strcmp(op,"execute")) {
            if (!sql || fields_in_request!=4) error="INVALID_INPUT";
            else if (strlen(sql)>MAX_SQL) error="LIMIT_EXCEEDED";
        } else if (protocol>=2 && !strcmp(op,"inspect")) {
            Json *include=NULL;
            int specified=json_object_object_get_ex(request,"include",&include);
            if (specified && protocol<4) error="UNSUPPORTED";
            else if (specified && (sections=requested_sections(include))<=0)
                error=sections ? "INVALID_INPUT" : "UNSUPPORTED";
            else if (fields_in_request==3+specified && !table) {
                if (!specified) inspect=LIST_K;
                else if (sections==INDEXES) inspect=INDEXES_K;
                else error="UNSUPPORTED";
            } else if (fields_in_request==4+specified && table && *table && strlen(table)<64) {
                struct scanner p={.s=table};
                if (lex(&p)==IDENT && !p.start && !table[p.at]) inspect=DESCRIBE_K;
                else error="INVALID_INPUT";
            } else error="INVALID_INPUT";
        } else error="UNSUPPORTED";
        if (error) {
            if (preview.started) end_preview(error,preview.script.token);
            fail_tx();
            Json *r=response(id && strlen(id)<=64 ? id : NULL,error);
            if (protocol>=3) put(r,"tx",str(tx_name()));
            int ok=reply(r);
            json_object_put(request);
            if (!ok) break;
            continue;
        }
        columns=json_object_new_array();
        rows=json_object_new_array();
        row=NULL;
        if (tx==IDLE) clear_changes();
        diagnosis=SIZE_MAX;
        label=has_snapshot=affected=0;
        name_count=field_count=projected=0;
        result_bytes=0;
        added=removed=used_index=0;
        memset(labels,0,sizeof labels);
        scan=(struct scanner){.s=inspect ? (table ? table : "") : sql,.kind=inspect};
        if (!inspect) sql_advance();
        statement=command_kind(scan);
        if (protocol==5 && tx==IDLE && (statement==SELECT_K || statement==EXPLAIN_K))
            query_deadline=now_ms()+300000;
        return 1;
    }
    return 0;
}

void sql_finish(uint64_t code) {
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
    if (tx!=ACTIVE && reap() && !code) code=INTERNAL;
    if (!code && !committing && expired()) code=TX_TIMEOUT;
    if (code>=sizeof errors/sizeof *errors) code=INTERNAL;
    if (scan.kind==TOO_LONG && (code==1 || code==2)) code=LIMIT;
    Json *r=NULL;
    if (!code) {
        r=success();
        if (!fits(r)) {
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
    if (protocol==5 && row) json_object_put(row);
    query_deadline=0;
    if (protocol==5 && statement==SELECT_K) {
        free(pks);
        pks=NULL;
        pk_cap=pk_count=pk_at=0;
    }
    reset_buffers();
    close_query();
    json_object_put(metadata);
    metadata=NULL;
    json_object_put(columns);
    json_object_put(rows);
    json_object_put(request);
#ifdef NX_FAULTS
    if (!code && can_publish) {
        stop_at("reply-before");
        const char *fault=getenv("NX_BULK_KILL");
        if (fault && !strcmp(fault,"reply-part")) {
            uint32_t h=htonl(20);
            transfer(channel,&h,4,1);
            transfer(channel,"{",1,1);
            _exit(99);
        }
    }
#endif
    if (preview.started) { preview_result(r); return; }
    if (!reply(r) || code==UNKNOWN) { reap(); exit(1); }
}

static volatile sig_atomic_t workers;
static void collect(int sig) {
    (void)sig;
    int saved=errno;
    while (waitpid(-1,NULL,WNOHANG)>0) --workers;
    errno=saved;
}

uint64_t sql_serve(void) {
    preview_recover();
#ifdef NX_FAULTS
    test_branch_recover();
#endif
    struct sockaddr_un addr={.sun_family=AF_UNIX,.sun_path="sql.sock"};
    int fd=socket(AF_UNIX,SOCK_STREAM,0);
    struct stat st;
    if (!lstat(addr.sun_path,&st) && S_ISSOCK(st.st_mode)) unlink(addr.sun_path);
    if (fd<0 || bind(fd,(struct sockaddr *)&addr,sizeof addr) || listen(fd,8)) { perror("sql.sock"); return 1; }
    struct sigaction action={0};
    action.sa_handler=collect;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGCHLD,&action,NULL)) return 1;
    sigset_t mask,old;
    sigemptyset(&mask);
    sigaddset(&mask,SIGCHLD);
    for (;;) {
        if (sigprocmask(SIG_BLOCK,&mask,&old)) return 1;
        while (workers>=8) sigsuspend(&old);
        if (sigprocmask(SIG_SETMASK,&old,NULL)) return 1;
        channel=accept(fd,NULL,NULL);
        if (channel<0) {
            if (errno==EINTR) continue;
            return 1;
        }
        if (sigprocmask(SIG_BLOCK,&mask,&old)) return 1;
        pid_t child=fork();
        if (!child) break;
        close(channel);
        if (child>0) ++workers;
        if (sigprocmask(SIG_SETMASK,&old,NULL)) return 1;
    }
    signal(SIGCHLD,SIG_DFL);
    if (sigprocmask(SIG_SETMASK,&old,NULL)) return 1;
    close(fd);
    struct timeval timeout={60,0};
    if (setsockopt(channel,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(channel,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout)) return 1;
    unsigned char supplied[KEY];
    if (!transfer(channel,supplied,KEY,0)) return 1;
    for (int k=0;k<3;++k) {
        volatile unsigned diff=0;
        for (int i=0;i<KEY;++i) diff|=supplied[i]^secret[k][i];
        if (enabled[k] && !diff) role=k+1;
    }
    memset(secret,0,sizeof secret);
    protocol=1;
    if (!role) {
        reply(response(NULL,"AUTH_FAILED"));
        return 1;
    }
    Json *hello=response(NULL,NULL);
    put(hello,"maxVersion",json_object_new_int(format==2 ? 5 : 3));
    if (format==2) {
        put(hello,"previewVersion",json_object_new_int(6));
        put(hello,"previewDetails",json_object_new_boolean(1));
        put(hello,"previewLimits",json_object_new_boolean(1));
    }
    return !reply(hello);
}

#include "client.h"
