// One local SQL session per worker. Revalidate parked children before reuse.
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
#include "state.h"

extern const NaxusString *nx_process_arg(int64_t);
static int channel=-1, channel_timed;
static int enabled[3]={1,0,0};
static unsigned char secret[3][KEY];
static uint64_t now_ms(void) {
#ifdef __APPLE__
    // Use the same sleep-inclusive monotonic clock and millisecond cutoff.
    uint64_t ns=clock_gettime_nsec_np(CLOCK_MONOTONIC);
    if (!ns) _exit(7);
    return ns/1000000;
#else
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC,&t)) _exit(7);
    return (uint64_t)t.tv_sec*1000+t.tv_nsec/1000000;
#endif
}
static int transfer(int fd, void *buf, size_t n, int writing) {
    unsigned char *p=buf;
    int active=fd==channel && tx==ACTIVE && !preview_deadline;
    // The next request length usually arrives after the client has
    // examined the preceding result. Wait before the four-byte read,
    // but try the body and all writes immediately.
    int wait=active && !writing && n==sizeof(uint32_t);
    uint64_t limit=0;
    while (n) {
        if (active || (fd==channel && preview_deadline)) {
            uint64_t now=now_ms(), until=preview_deadline ? preview_deadline : deadline;
            if (active) {
                // Try the exact unread or unsent suffix first. On back
                // pressure, bound the wait even across interruptions.
                int first=!limit;
                if (first) limit=now+60000;
                if (limit<until) until=limit;
                // The configured socket timeout can bound the first
                // read by itself when the transaction has longer left.
                // On interruption use poll with the original cutoff.
                if (wait && first && channel_timed && deadline>limit) {
                    ssize_t got=recv(fd,p,n,0);
                    if (got<0 && errno==EINTR) continue;
                    if (got<=0 || now_ms()>=until) return 0;
                    p+=got;
                    n-=got;
                    wait=0;
                    limit=0;
                    continue;
                }
            }
            if (now>=until) return 0;
            if (!active || wait) {
                int ms=until-now>60000 ? 60000 : (int)(until-now);
                struct pollfd ready={fd,writing ? POLLOUT : POLLIN,0};
                int count=poll(&ready,1,ms);
                if (count<0 && errno==EINTR) continue;
                if (count<=0) return 0;
                if (active) {
                    wait=0;
                    continue; // Recheck the deadline before touching the socket.
                }
            }
        }
        ssize_t r;
        if (active || (fd==channel && preview_deadline)) {
            r=writing ? send(fd,p,n,MSG_DONTWAIT) : recv(fd,p,n,MSG_DONTWAIT);
            if (r<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) { wait=1; continue; }
        } else r=writing ? write(fd,p,n) : read(fd,p,n);
        if (r<0 && errno==EINTR) continue;
        if (r<=0) return 0;
        limit=0;
        p+=r;
        n-=r;
    }
    return 1;
}

static int send_frame(const char *data,size_t n,int final) {
    if (n>MAX_FRAME) return 0;
    uint32_t h=htonl((uint32_t)n);
    // A transaction waits for every reply, including the final receipt.
    // Preserve the same exact partial-transfer and deadline handling.
    if ((tx==ACTIVE || final) && !preview_deadline && protocol==5 && n<=1024) {
        unsigned char frame[4+1024];
        memcpy(frame,&h,4);
        memcpy(frame+4,data,n);
        return transfer(channel,frame,4+n,1);
    }
    return transfer(channel,&h,4,1) && transfer(channel,(void *)data,n,1);
}

static int send_body(const char *data,size_t n) {
    return send_frame(data,n,0);
}

static int send_json(Json *obj) {
    const char *data=json_object_to_json_string_ext(obj,JSON_C_TO_STRING_PLAIN);
    return data && send_body(data,strlen(data));
}

#include "request-frame.h"

static Json *read_frame(int (*read_part)(void *,size_t),PlainExecute *fields) {
    if (fields) *fields=(PlainExecute){0};
    uint32_t h;
    char data[MAX_FRAME+1];
    if (!read_part(&h,4)) return NULL;
    uint32_t n=ntohl(h);
    // Consume exactly this request. WAL admission checks whether client
    // bytes are still queued, even when the client half-closes its socket.
    if (!n || n>MAX_FRAME || !read_part(data,n)) return NULL;
    data[n]=0;
    if (role && protocol==5 && (tx==IDLE || (tx==ACTIVE && tx_protocol==5)) &&
        !preview_deadline && n<=MAX_SQL+256) {
        Json *plain=plain_execute((const unsigned char *)data,n,fields);
        if (plain) return plain;
    }
    if (memchr(data,0,n)) return NULL;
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

static Json *receive_frame(int (*read_part)(void *,size_t)) {
    return read_frame(read_part,NULL);
}

static int read_channel(void *buf,size_t n) {
    return transfer(channel,buf,n,0);
}

static Json *receive_json(void) {
    return receive_frame(read_channel);
}

static int reply(Json *r) {
    int ok=send_json(r);
    json_object_put(r);
    return ok;
}

#include "preview/limits.h"
#include "storage/bridge.h"
static int poll_client(void) {
    // Usually the client is waiting for this reply. Check without consuming
    // a byte of a pipelined request or waiting for the socket timeout.
    char c;
    ssize_t n;
    do n=recv(channel,&c,1,MSG_PEEK|MSG_DONTWAIT); while (n<0 && errno==EINTR);
    if (n<0) return errno==EAGAIN || errno==EWOULDBLOCK ? 0 : CANCELLED;
    if (!n) return CANCELLED;
    // Unread bytes can coexist with a hangup. Keep checking for it.
    struct pollfd watch={channel,POLLIN,0};
    int ready;
    do ready=poll(&watch,1,0); while (ready<0 && errno==EINTR);
    return ready<0 || (watch.revents&(POLLHUP|POLLERR|POLLNVAL)) ? CANCELLED : 0;
}
#include "statement.h"
// The v1-v5 wire protocols carry SQL text only.
uint64_t sql_argument(void) { return NO_DEFAULT; }
#include "migrate/copy.h"
#include "storage/branch.h"
uint64_t sql_start_error(uint64_t error) {
    reap();
    fprintf(stderr,"%s\n",error==BUSY ? "BUSY" : "STORAGE_ERROR");
    return 1;
}

#include "preview/script.h"
#include "preview/diff.h"
#include "preview/samples.h"
#include "preview/compare.h"
#include "preview/details.h"
#include "preview/server.h"

static int admit(void) {
    Json *r=success();
    if (protocol==5 && writer_view && !preview.started && !isolated) {
        if (!checked_frame(r,&admitted)) { json_object_put(r); return 0; }
        return 1;
    }
    int ok=preview.started ? preview.result_bytes+preview_size(r)<=RESULT_BYTES : fits(r);
    json_object_put(r);
    return ok;
}

// Only a repeated read has work in flight here. Small projections
// and scalar results can start small; json-c grows both arrays on demand.
static int range_output(void) {
    columns=json_object_new_array_ext(4);
    // Use the inclusive span only as a small allocation hint. Predicates,
    // gaps and aggregates can all change the actual number of results.
    int capacity=1;
    if (ahead.digits.lo && ahead.frame[0]==VIEW_LAST_RANGE) {
        Word width=number(ahead.frame+HIGH_DIGITS,4)-number(ahead.frame+LOW_DIGITS,4);
        if (width<64) capacity=(int)width+1;
    }
    rows=columns ? json_object_new_array_ext(capacity) : NULL;
    if (columns && rows) return 1;
    // The reader may already be writing a full pipe. Close both ends
    // before waiting. Do not leave a frame to be consumed by a retry.
    reap();
    release_statement();
    return 0;
}

uint64_t sql_next(void) {
    for (;;) {
        PlainExecute fields={0};
        request=preview.started ? preview_request() : read_frame(read_channel,&fields);
        if (!request) break;
        int plain=fields.id!=NULL;
        const char *id=plain ? fields.id : string_field(request,"id");
        const char *op=plain ? "execute" : string_field(request,"op");
        Json *v=plain ? NULL : get(request,"v");
        int64_t version_number=plain ? 5 : json_object_get_int64(v);
        // Never inherit a parked engine into a preview or another protocol.
        if (parked_view && (version_number!=5 || !op || strcmp(op,"execute"))) {
            if (reap()) return 0;
        }
#ifdef NX_FAULTS
        if (test_branch_request()) continue;
#endif
        const char *sql=NULL, *table=NULL;
        int fields_in_request=plain ? 4 : json_object_object_length(request);
        int inspect=0;
        sections=15;
        const char *error=NULL;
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
        if (!id || !*id || (plain ? fields.id_size : strlen(id))>64 || !op ||
            (!plain && !json_object_is_type(v,json_type_int)))
            error="INVALID_INPUT";
        else if (version_number!=protocol || (tx!=IDLE && protocol!=tx_protocol)) error="UNSUPPORTED";
        else if (!strcmp(op,"execute")) {
            sql=plain ? fields.sql : string_field(request,"sql");
            if (!sql || fields_in_request!=4) error="INVALID_INPUT";
            else if ((plain ? fields.sql_size : strlen(sql))>MAX_SQL) error="LIMIT_EXCEEDED";
        } else if (protocol>=2 && !strcmp(op,"inspect")) {
            table=string_field(request,"table");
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
            forget_range();
            if (preview.started) end_preview(error,preview.script.token);
            fail_tx();
            Json *r=response(id && strlen(id)<=64 ? id : NULL,error);
            if (protocol>=3) put(r,"tx",str(tx_name()));
            int ok=reply(r);
            json_object_put(request);
            if (!ok) break;
            continue;
        }
        if (!preview.started && ahead.phase==RANGE_READY) {
            // Submit only a read after validation and the deadline.
            // Allocate the two result arrays while it checks the view.
            prepare_statement(sql,inspect,table);
            start_read_ahead(sql,plain);
            if (ahead.phase==RANGE_SENT) {
                if (!range_output()) return 0;
            } else statement_output();
        } else start_statement(sql,inspect,table);
        return 1;
    }
    drop_tx_generation();
    return 0;
}

// A rejected generation has produced no rows. Keep the original request,
// authentication and deadline, but discard all provisional query state.
uint64_t sql_reset_read(void) {
    int update=statement==UPDATE_K && writer_view && role>=2 &&
        !applying && !staged && !operations && !affected;
    if (view_state!=VIEW_REJECTED || (statement!=SELECT_K && !update) || protocol!=5 ||
        tx!=IDLE || isolated || has_snapshot) return INTERNAL;
    if (reap()) return INTERNAL;
    if (expired()) return TX_TIMEOUT;
    QueryDeadline until=query_deadline;
    Json *original=json_object_get(request);
    release_statement();
    request=original;
    start_statement(string_field(request,"sql"),0,NULL);
    query_deadline=until;
    return 0;
}

static int reply_statement(Json *r,uint64_t code,const Receipt *receipt) {
    if (code || !receipt->body) return reply(r);
    int final=tx==IDLE && (statement==COMMIT_K || statement==ROLLBACK_K);
    int sent=send_frame(receipt->body,receipt->length,final);
    json_object_put(r);
    return sent;
}

void sql_finish(uint64_t code) {
    Receipt receipt=admitted;
    int auto_ack=tx==IDLE && admitted.owner && writer_view && parked_view;
    // A preview may decorate its result. In an ordinary transaction
    // intermediate results are final for this statement only. They
    // never count as a preflight or confirmation of a commit.
    int ordinary=protocol==5 && !preview.started && !isolated;
    int direct=ordinary && statement==SELECT_K && tx==IDLE;
    int intermediate=ordinary && statement!=COMMIT_K && (tx==ACTIVE || statement==ROLLBACK_K);
    // A successful intermediate edit can release its input and temporary
    // arrays while the client inspects the reply. No further request may
    // start until the borrowed statement state has been released.
    int defer=intermediate && tx==ACTIVE && !admitted.owner &&
        (statement==INSERT_K || statement==UPDATE_K || statement==DELETE_K);
    struct PendingFrame frame;
    frame.size=0;
    int control=ordinary && !admitted.owner && (statement==BEGIN_K || statement==ROLLBACK_K);
    Json *r=(defer || control) ? build_response(&code,&receipt,&frame)
                  : finish_statement(&code,(direct || intermediate) ? &receipt : NULL);
    if (control || (defer && code)) { release_statement(); defer=0; }
#ifdef NX_FAULTS
    if (!code && (statement==COMMIT_K || (tx==IDLE && mutating(statement)))) {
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
    int sent=frame.size ? transfer(channel,frame.bytes,frame.size,1) :
        reply_statement(r,code,&receipt);
    if (defer) release_statement();
    if (!sent || code==UNKNOWN) { reap(); exit(1); }
    complete_read_ahead(!code && (direct || (ordinary && statement==UPDATE_K && (tx==ACTIVE || auto_ack))));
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
    sql_latest_open();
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
    channel_timed=1; // Both 60-second socket timeouts are installed.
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
