// Private channels per engine child. Only the engine child changes
// directory and owns the legacy stdin/stdout, globals and exit paths.
#include <dirent.h>
#include <limits.h>
#include "../../engine/snapshot/branch-api.h"
static int isolated;

#include "records.h"
static int link_fd=-1, data_fd=-1, root_fd=-1, creating;
// Readers and parked writers each have a private request pipe. Keep
// writer FDs separate from read-ahead. One-shot commits and migration
// still use a duplex socket with a write shutdown.
static int reader_input=-1, writer_input=-1, next_batch_event;
static int view_request_fd(void) {
    if (writer_input>=0) return writer_input;
    return reader_input>=0 ? reader_input : link_fd;
}
// Only the current snapshot's COPY stream can be read ahead. One range
// request is outstanding at a time. Never buffer a WAL acknowledgement.
static unsigned char range_input[16384];
static size_t range_at, range_end;
static uint64_t range_received;
static pid_t engine;
static int load_migration(void);
static unsigned char version[16];
static void stop_at(const char *point) {
#ifdef NX_FAULTS
    const char *stop=getenv("NX_BULK_KILL");
    if (stop && !strcmp(stop,point)) _exit(99);
#else
    (void)point;
#endif
}

#include "layout.h"
#include "idle-view.h"
#include "catalog-replies.h"
#include "point-reply.h"
#include "read-ahead.h"

static int check_head(void) {
    return inspect_head(data_fd,isolated,creating,&db_token);
}

static int database(const char *dir, int init) {
    creating=init;
    if (init && mkdir(dir,0700) && errno!=EEXIST) return 0;
    root_fd=open(dir,O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (!owned(root_fd,1) || fchdir(root_fd)) return 0;
    if (flock(root_fd,LOCK_EX|LOCK_NB)) return errno==EWOULDBLOCK ? -1 : 0;
    if (init) {
        DIR *list=opendir(".");
        if (!list) return 0;
        struct dirent *entry;
        errno=0;
        while ((entry=readdir(list))) {
            if (strcmp(entry->d_name,".") && strcmp(entry->d_name,"..")) break;
        }
        int empty=!entry && !errno;
        closedir(list);
        if (!empty || mkdir("data",0700)) return 0;
    } else {
        format=sql_format(root_fd,&db_token);
        if (!format) return 0;
    }
    data_fd=open("data",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    return owned(data_fd,1) && (init || check_head());
}

uint64_t sql_publish(void) {
    return publish_marker(root_fd,data_fd,db_token,stop_at);
}

// These events are independent of stderr diagnostics. A WAL write is never
// attempted until the parent can observe the admission byte.
void sql_storage_ready(Word token, Word seq) {
    unsigned char h[16];
    encode(h,8,token);
    encode(h+8,8,seq);
    if (!transfer(1,h,sizeof h,1)) _exit(7);
}
void sql_before_log(void) {
    if (isolated && !bk_branch_alive()) _exit(20);
    char byte;
    ssize_t n;
    do n=recv(channel,&byte,1,MSG_PEEK|MSG_DONTWAIT); while (n<0 && errno==EINTR);
    if (!n || (n<0 && errno!=EAGAIN && errno!=EWOULDBLOCK)) _exit(20);
    if (expired()) _exit(21);
    if (progress) atomic_fetch_or(&progress->counts,WAL_ADMITTED);
    byte='W';
    if (!transfer(1,&byte,1,1)) _exit(7);
}
void sql_committed(Word token, Word seq) {
    if (writer_view) {
        release_view_pin();
        stop_at("sql-unpinned");
#ifdef NX_FAULTS
        if (view.wal[0].st_size || view.wal[1].st_size) stop_at("sql-unpinned-pending");
        const char *fault=getenv("NX_BULK_KILL");
        if (fault && !strcmp(fault,"sql-commit-part")) {
            unsigned char partial[8];
            encode(partial,8,token);
            (void)transfer(1,partial,sizeof partial,1);
            _exit(99);
        }
        if (fault && !strcmp(fault,"sql-commit-token")) token^=1;
        if (fault && !strcmp(fault,"sql-commit-seq")) --seq;
#endif
    }
    sql_storage_ready(token,seq);
}

// The same low-level status can describe invalid input during replay or a
// rejected mutation. Interpret operation errors only after successful replay.
static int applying, expect_park, park_after_index;
static enum { FOLLOW_NONE, FOLLOW_INDEX, FOLLOW_ROW, FOLLOW_OUTER, FOLLOW_INNER } follow;
static size_t slice_width,slice_offset;
static unsigned char follow_key[9];
static int reap(void) {
    drop_point_reply();
    forget_range();
    discard_catalog_replies();
    follow=FOLLOW_NONE;
    parked_view=reusable_view=writer_view=next_batch_event=expect_park=park_after_index=0;
    view_state=VIEW_DIRECT;
    range_at=range_end=0;
    range_received=0;
    // End the request stream and release a blocked producer before waiting.
    if (reader_input>=0) {
        close(reader_input);
        reader_input=-1;
    }
    if (writer_input>=0) {
        close(writer_input);
        writer_input=-1;
    }
    if (link_fd<0) return 0;
    close(link_fd);
    link_fd=-1;
    int status;
    pid_t done;
    do done=waitpid(engine,&status,0); while (done<0 && errno==EINTR);
    if (done!=engine || !WIFEXITED(status)) return INTERNAL;
    switch (WEXITSTATUS(status)) {
        case 0: return 0;
        case 5: return applying ? DUP_KEY : INTERNAL;
        case 6: return applying ? LIMIT : INTERNAL;
        case 9: return BUSY;
        case 10: return applying ? CONFLICT : INTERNAL;
        case 11: return INTERNAL; // A staged key disappeared, never an SQL zero-row match.
        case 20: return CANCELLED;
        case 21: return TX_TIMEOUT;
        default: return INTERNAL;
    }
}
void sql_child_exit(uint64_t code) { _exit((int)code); }

// A stale response is only valid before any range has been executed.
// Any transport error is final for this statement.
static int exchange_event(unsigned char request_byte,int row_rollback) {
    unsigned char reply_byte;
    if (range_at!=range_end) return INTERNAL;
    uint64_t start=row_rollback ? offer_park() : 0;
    if (!transfer(view_request_fd(),&request_byte,1,1)) return INTERNAL;
    if (start) {
        int status=take_park(start);
        if (status) return status;
    }
    if (!transfer(link_fd,&reply_byte,1,0)) return INTERNAL;
    if (reply_byte==VIEW_STALE) return 0;
    return reply_byte==request_byte ? 1 : INTERNAL;
}

static int view_event(unsigned char request_byte) {
    return exchange_event(request_byte,0);
}

static int park_writer(int row_rollback) {
    if (exchange_event(VIEW_PARK,row_rollback)!=1) { reap(); return INTERNAL; }
    parked_view=1;
    range_at=range_end=0;
    return 0;
}
uint64_t sql_release(void) {
    if (point_waiting || (point_reply && atomic_load(&point_reply->state)!=POINT_PIPE)) {
        reap();
        return INTERNAL;
    }
    if (writer_view && !parked_view && tx==ACTIVE && range_at==range_end) {
        // Only complete definitions of the pinned base can survive a
        // row-only rollback. Never keep private data or infer this from
        // the last statement. A failed park or stale resume reaps both.
        int keep=statement==ROLLBACK_K && view_state==VIEW_DIRECT &&
            !catalog_replies.building && row_changes_only();
        int status=park_writer(keep);
        if (!keep || status) discard_catalog_replies();
        return status;
    }
    return reap();
}

static int finish_view(uint64_t code) {
    if (ahead.phase==RANGE_SENT) { reap(); return INTERNAL; }
    if (writer_view && parked_view && !code) return 0;
    if (view_state!=VIEW_DIRECT) { reap(); return INTERNAL; }
    if (!code && (expect_park || follow!=FOLLOW_NONE)) { reap(); return INTERNAL; }
    if (reusable_view && parked_view && !code && has_snapshot && !expired()) return 0;
    if (code || !reusable_view || parked_view || !has_snapshot || expired()) return reap();
    int status=view_event(VIEW_PARK);
    if (status!=1) {
        int error=reap();
        return status ? status : error;
    }
    range_at=range_end=0;
    parked_view=1;
    return 0;
}

static int send_commit(int row_tx) {
    if (used_change<4 || used_change>SQL_CHANGE_BYTES) return 0;
    unsigned char *prefix=commit_frame+COMMIT_EVENT;
    unsigned char *first=writer_view ? commit_frame : prefix;
    if (writer_view) {
        first[0]=row_tx ? VIEW_COMMIT_ROWS : VIEW_COMMIT;
        encode(first+1,8,tx==ACTIVE ? deadline : 0);
    }
    memcpy(prefix,version,16);
    encode(prefix+16,4,used_change);
    encode(changes,4,operations);
    // The payload is already in place. A short write can only resume at
    // the unsent suffix, before the engine can admit this transaction.
    return transfer(view_request_fd(),first,(size_t)(changes-first)+used_change,1);
}

static int commit_group(void) {
    unsigned char event, after[16];
    int unchanged_catalog=writer_view && row_changes_only();
    int row_tx=unchanged_catalog && tx==ACTIVE && statement==COMMIT_K;
    if (!send_commit(row_tx)) {
        reap();
        return INTERNAL;
    }
    if (!writer_view && shutdown(link_fd,SHUT_WR)) { reap(); return UNKNOWN; }
    ssize_t received;
    do received=read(link_fd,&event,1); while (received<0 && errno==EINTR);
    if (received<0) { reap(); return UNKNOWN; }
    if (!received) {
        int error=reap();
        return error ? error : INTERNAL;
    }
    int complete=event=='W' && transfer(link_fd,after,sizeof after,0);
    if (!complete || number(after,8)!=db_token || number(after+8,8)!=base_seq+1) {
        reap();
        return UNKNOWN;
    }
    if (writer_view) {
        // The exact successor acknowledges both durability and pin release.
        parked_view=1;
        range_at=range_end=0;
        int row=tx==IDLE && (statement==INSERT_K || statement==UPDATE_K || statement==DELETE_K);
        next_batch_event=row_tx ? VIEW_BEGIN : row ? VIEW_EDIT : 0;
        // Retain only complete base definitions across an acknowledged
        // row-only commit. A stale resume still reaps the child and cache.
        if (!unchanged_catalog) discard_catalog_replies();
        // The response still uses base_seq+1. Only the next acquisition
        // consumes the newly acknowledged version.
        memcpy(version,after,sizeof version);
        applying=0;
    } else if (reap()) return UNKNOWN;
    return 1;
}

static int preview_changes(void);
static int mutating(int kind);

// Keep both pipe ends clear of dup2's targets, even if a standard FD was
// closed at launch. The session owns neither end until fork succeeds.
static int reader_pipe(int ends[2]) {
    if (pipe(ends)) return 0;
    for (int i=0;i<2;++i) {
        if (ends[i]<=STDERR_FILENO) {
            int fd=fcntl(ends[i],F_DUPFD_CLOEXEC,STDERR_FILENO+1);
            if (fd<0) goto fail;
            close(ends[i]);
            ends[i]=fd;
        } else if (fcntl(ends[i],F_SETFD,FD_CLOEXEC)) goto fail;
    }
    return 1;
fail:
    close(ends[0]);
    close(ends[1]);
    return 0;
}

static int start_engine(int reuse) {
    int pair[2], request[2];
    if (reuse) {
        if (!reader_pipe(pair)) return INTERNAL;
        if (!reader_pipe(request)) {
            close(pair[0]);
            close(pair[1]);
            return INTERNAL;
        }
    } else if (socketpair(AF_UNIX,SOCK_STREAM,0,pair)) return INTERNAL;
    if (reuse && writer_view && !isolated) open_point_reply();
    engine=fork();
    if (!engine) {
        close(pair[0]);
        if (reuse) close(request[1]);
        int in=reuse ? request[0] : pair[1];
        if (fchdir(data_fd) || dup2(in,0)<0 || dup2(pair[1],1)<0) _exit(7);
        if (reuse) close(in);
        if (pair[1]>1) close(pair[1]);
        if (!freopen("/dev/null","w",stderr)) _exit(7);
        return 0;
    }
    close(pair[1]);
    if (reuse) close(request[0]);
    if (engine<0) {
        drop_point_reply();
        close(pair[0]);
        if (reuse) close(request[1]);
        return INTERNAL;
    }
    link_fd=pair[0];
    reader_input=reuse && !writer_view ? request[1] : -1;
    writer_input=reuse && writer_view ? request[1] : -1;
    return 1;
}

// Return 0 only inside the child, 1 on parent success, otherwise a SQL error.
uint64_t sql_launch(uint64_t mode) {
    if (ahead.phase==RANGE_SENT && view_state==VIEW_BROKEN) return INTERNAL;
    if (ahead.phase==RANGE_SENT && ahead.frame[0]==VIEW_EDIT_RANGE &&
        (mode!=4 || !resume_update())) return INTERNAL;
    if (mode==6 && view_state!=VIEW_DIRECT) return INTERNAL;
    if (mode==4 && tx==ACTIVE) return link_fd>=0 ? 1 : INTERNAL;
    int reuse=mode==4 && !isolated && protocol==5 && tx==IDLE && statement==SELECT_K;
    int writer=mode==4 && !isolated && role>=2 && protocol==5 && tx==IDLE &&
        (mutating(statement) || statement==BEGIN_K);
    if (writer && parked_view && writer_view) {
        int row=statement==INSERT_K || statement==UPDATE_K || statement==DELETE_K;
        int candidate=row ? VIEW_EDIT : statement==BEGIN_K ? VIEW_BEGIN : 0;
        if (statement==UPDATE_K && next_batch_event==VIEW_EDIT) {
            next_batch_event=parked_view=0;
            view_state=VIEW_PENDING;
            clear_changes();
            return 1;
        }
        int status=view_event(candidate && candidate==next_batch_event ? candidate : VIEW_RESUME);
        next_batch_event=0;
        if (status==1) {
            parked_view=0;
            base_seq=number(version+8,8);
            has_snapshot=1;
            clear_changes();
            return 1;
        }
        // Stale was signalled before reading any data or sending an edit.
        if (status) { reap(); return INTERNAL; }
    }
    if (reuse && parked_view && reusable_view) {
        // Only cached catalog entries are available until the first miss.
        // The child is still unpinned; do not advertise a snapshot yet.
        parked_view=0;
        view_state=VIEW_PENDING;
        clear_changes();
        return 1;
    }
    if (isolated && mode==6) {
        int error=preview_changes();
        if (error) return error;
    }
    int promote=mode==6 && writer_view && !parked_view && link_fd>=0 &&
        range_at==range_end && !isolated && protocol==5 && (has_snapshot || tx==ACTIVE);
    if (!promote && reap()) return INTERNAL;
    applying=0;
    if (mode==6) {
#ifdef NX_FAULTS
        // Release each writer independently after binding the same generation.
        if (getenv("NX_SQL_BARRIER")) {
            char path[64];
            snprintf(path,sizeof path,".writer.%d",getpid());
            int f=open(path,O_WRONLY|O_CREAT|O_EXCL,0600);
            if (f<0 || close(f)) return INTERNAL;
            for (int i=0;!access(path,F_OK);++i) {
                if (i>=1000) return CANCELLED;
                usleep(10000);
            }
        }
#endif
        if (!operations || operations>64 || base_seq==ULLONG_MAX || !admit()) return LIMIT;
    }
    if (isolated && (mode==1 || !bk_branch_alive())) return CANCELLED;
    if (promote) {
        // The engine already owns all five descriptors. Its publication
        // lock protects the identity check immediately before WAL admission.
        applying=1;
        return commit_group();
    }
    if (mode!=1 && !check_head()) return INTERNAL;
    writer_view=writer;
    reusable_view=reuse;
    int started=start_engine(reuse || writer);
    if (started!=1) return started;
    if (mode==1) {
        if (migration_fd>=0) return load_migration();
        unsigned char initial[32+META_SIZE];
        size_t size=initial_catalog(initial);
        int ok=transfer(link_fd,initial,size,1);
        if (reap() || !ok) return INTERNAL;
        return 1;
    }
    unsigned char ready[16];
    if (!transfer(link_fd,ready,sizeof ready,0)) {
        int error=reap();
        return error ? error : INTERNAL;
    }
    if (number(ready,8)!=db_token) { reap(); return INTERNAL; }
    if (mode==6) {
        if (memcmp(ready,version,sizeof version)) { reap(); return CONFLICT; }
        applying=1;
        return commit_group();
    }
    has_snapshot=1;
    memcpy(version,ready,sizeof ready);
    base_seq=number(ready+8,8);
    clear_changes();
    return 1;
}

// Set only while checking a failed statement. A batch can end in the
// middle of any COPY field. Distinguish that cutoff from true EOF.
static uint64_t failed_limit;
static int failed_status;
static int poll_client(void);
static ssize_t failed_receive(void) {
    if (range_received>=failed_limit) {
        failed_status=0;
        return 0;
    }
    size_t n=failed_limit-range_received;
    if (n>sizeof range_input) n=sizeof range_input;
    for (;;) {
        if (expired()) { failed_status=TX_TIMEOUT; return 0; }
        if (poll_client()) { failed_status=CANCELLED; return 0; }
        struct pollfd ready={link_fd,POLLIN,0};
        int count=poll(&ready,1,10);
        if (!count || (count<0 && errno==EINTR)) continue;
        if (count<0) return -1;
        ssize_t got=read(link_fd,range_input,n);
        if (got<0 && errno==EINTR) continue;
        return got;
    }
}

static int range_read(unsigned char *out,size_t n) {
    while (n) {
        if (range_at==range_end) {
            // An incomplete catalog replay cannot borrow bytes from a
            // pending user range that the plan has not yet confirmed.
            if (ahead.phase==RANGE_SENT) return 0;
            ssize_t got;
            if (failed_limit) got=failed_receive();
            else {
                do got=read(link_fd,range_input,sizeof range_input); while (got<0 && errno==EINTR);
            }
            if (got<=0) return 0;
            range_at=0;
            range_end=(size_t)got;
            range_received+=range_end;
            capture_catalog(range_end);
        }
        size_t take=range_end-range_at;
        if (take>n) take=n;
        memcpy(out,range_input+range_at,take);
        range_at+=take;
        out+=take;
        n-=take;
    }
    return 1;
}

static void prepare_range_reply(void);
static int base_range(const unsigned char *lo, size_t l, const unsigned char *hi, size_t h) {
    unsigned char buf[VIEW_REQUEST], reply[19];
    if (parked_view || view_state==VIEW_BROKEN || view_state==VIEW_REJECTED) return INTERNAL;
    if (follow!=FOLLOW_ROW && follow!=FOLLOW_INNER && range_at!=range_end) return INTERNAL;
    if (!l || l>256 || !h || h>256) return INTERNAL;
#ifdef NX_FAULTS
    // Log the newly planned bounds, before merging private edits. A hinted
    // request may already be in flight. This trace does not count writes.
    const char *trace=getenv("NX_SQL_TRACE");
    if (trace && (lo[0]==0x20 || lo[0]==0x30)) {
        FILE *log=fopen(trace,"a");
        if (!log) return INTERNAL;
        for (size_t i=0;i<l;++i) fprintf(log,"%02x",lo[i]);
        fputc(' ',log);
        for (size_t i=0;i<h;++i) fprintf(log,"%02x",hi[i]);
        fputc('\n',log);
        if (fclose(log)) return INTERNAL;
    }
#endif
    size_t prefix=0;
    range_received=0;
    if (replay_catalog(lo,l,hi,h)) {
        if (range_end<sizeof header || memcmp(range_input,header,sizeof header)) return INTERNAL;
        range_at=sizeof header;
        return 0;
    }
    {
#ifdef NX_FAULTS
        const char *miss=getenv("NX_SQL_CATALOG_MISS");
        if (miss && writer_view && catalog_range(lo,l,hi,h)) {
            FILE *log=fopen(miss,"a");
            if (!log || fprintf(log,"%02x\n",lo[0])<0 || fclose(log)) return INTERNAL;
        }
#endif
        int combined=view_state==VIEW_PENDING;
        if (expect_park) {
            if (l!=9 || h!=9 || lo[0]!=0x20 || memcmp(lo,hi,5)) return INTERNAL;
            int order=memcmp(lo+5,hi+5,4);
            if (expect_park==VIEW_LAST_INDEX_ROW ||
                (expect_park==VIEW_LAST_POINT && !combined && joining_point())) {
                if (view_state!=VIEW_DIRECT || !has_snapshot || order || !reusable_view ||
                    writer_view || isolated || protocol!=5 || tx!=IDLE || statement!=SELECT_K) return INTERNAL;
            } else if (!combined || order>0 || (expect_park==VIEW_LAST_POINT && order)) return INTERNAL;
        }
        if (combined && writer_view && (expect_park || statement!=UPDATE_K ||
            tx!=IDLE || isolated || protocol!=5 || role<2 || has_snapshot || staged)) return INTERNAL;
        if (follow==FOLLOW_ROW || follow==FOLLOW_INNER) {
            // The index entry or outer row was decoded independently.
            // Never send the second request again, even on EOF.
            int expected=follow==FOLLOW_ROW ? VIEW_LAST_INDEX_ROW : VIEW_LAST_POINT;
            if (expect_park!=expected || visible ||
                memcmp(lo,follow_key,sizeof follow_key)) return INTERNAL;
            // ON may fail before the next row fetch. Include bytes from
            // the outer read in the inner COPY's failure boundary so its
            // trailer and release marker are still checked in that case.
            if (follow==FOLLOW_INNER) range_received=range_end-range_at;
            follow=FOLLOW_NONE;
        } else {
            size_t n=tuple(buf+5,lo,l,hi,h);
            buf[0]=expect_park ? expect_park : combined ? (writer_view ? VIEW_EDIT_RANGE : VIEW_RANGE) : 4;
            if (follow==FOLLOW_OUTER) {
                if (!combined || buf[0]!=VIEW_RANGE || n!=VIEW_POINT || visible) return INTERNAL;
                buf[0]=VIEW_CHAIN;
                memcpy(buf+5+n,follow_key,VIEW_PREFIX);
                n+=VIEW_PREFIX;
                encode(buf+5+n,2,slice_width);
                encode(buf+5+n+2,2,slice_offset);
                n+=4;
                if (!outer_point(buf,n+5)) return INTERNAL;
            } else if (follow==FOLLOW_INDEX) {
                if (!combined || buf[0]!=VIEW_RANGE || n!=VIEW_INTERVAL || visible) return INTERNAL;
                buf[0]=VIEW_FOLLOW;
                memcpy(buf+5+n,follow_key,VIEW_PREFIX);
                n+=VIEW_PREFIX;
                if (!index_equality(buf,n+5)) return INTERNAL;
            }
            encode(buf+1,4,n);
            if (combined) view_state=VIEW_BROKEN;
            if (!submit_range(buf,n+5,combined)) return INTERNAL;
            if (point_waiting) {
                if (combined || l!=9 || h!=9 || memcmp(lo,hi,9) || !same_writer()) return INTERNAL;
                int error=take_point(lo);
                if (error) return error;
                // Only the complete, validated shared response can set
                // range_received here. Leave the pipe path untouched.
                if (range_received) {
                    range_at=sizeof header;
                    return 0;
                }
            }
        }
        if (combined) {
            if (expect_park==VIEW_LAST_RANGE || expect_park==VIEW_LAST_POINT ||
                joining_point() || (ahead.phase==RANGE_PROPOSED && ahead.length==INDEX_FRAME))
                prepare_range_reply();
            if (!range_read(reply,1)) return INTERNAL;
            if (reply[0]==VIEW_STALE) {
                if (range_at==range_end) view_state=VIEW_REJECTED;
                return INTERNAL;
            }
            prefix=1;
        }
    }
    if (!range_read(reply+prefix,19-prefix) || memcmp(reply,header,19)) return INTERNAL;
    if (point_started) finish_point_wait();
    if (prefix) {
        if (writer_view) base_seq=number(version+8,8);
        has_snapshot=1;
        view_state=VIEW_DIRECT;
    }
    return 0;
}

// Covers empty ranges and binding errors based solely on cached definitions.
// A partial frame, unexpected EOF or invalid reply is never a stale signal.
uint64_t sql_confirm_view(void) {
    // No RESUME or rebind when binding failed before consuming a sent
    // frame. Preserve the statement error; finish_view rejects success
    // and closes both pipes before waiting for the producer.
    if (ahead.phase==RANGE_SENT) return view_state==VIEW_BROKEN ? INTERNAL : 1;
    if (view_state==VIEW_DIRECT) return 1;
    if (view_state==VIEW_PENDING) {
        int status=view_event(writer_view ? VIEW_EDIT : VIEW_RESUME);
        if (status==1) {
            if (writer_view) base_seq=number(version+8,8);
            has_snapshot=1;
            view_state=VIEW_DIRECT;
            return 1;
        }
        view_state=status==0 ? VIEW_REJECTED : VIEW_BROKEN;
    }
    if (view_state==VIEW_REJECTED) {
        // STALE ends this worker. Even a separately delivered trailing
        // byte invalidates the refusal and must prevent rebinding.
        unsigned char extra;
        ssize_t n;
        do n=read(link_fd,&extra,1); while (n<0 && errno==EINTR);
        if (!n) return 0;
        view_state=VIEW_BROKEN;
    }
    return INTERNAL;
}

// Borrow a complete COPY row only until the next cursor operation. A
// private edit or a retained base tuple must go through the ordered merge.
// Leave split records, trailers and invalid framing to the streaming reader.
static int buffered_row(const unsigned char **k,const unsigned char **v,size_t *n) {
    if (pending>=0 || cursor!=stop || range_at>=range_end) return 0;
    size_t left=range_end-range_at;
    const unsigned char *p=range_input+range_at;
    // Two fields and a nine-byte key, independent of the key's contents.
    static const unsigned char fields[]={0,2,0,0,0,9};
    if (left<19 || memcmp(p,fields,sizeof fields)) return 0;
    size_t size=number(p+15,4);
    if (size>sizeof base_value || size>left-19) return 0;
    *k=p+6;
    *v=p+19;
    *n=size;
    range_at+=19+size;
    return 1;
}

// A replayed catalog entry or a small index range often fits in one
// read. Check all lengths before advancing. Split and malformed tuples
// stay on the streaming path. The caller still merges private edits.
static int buffered_pair(void) {
    if (range_at>=range_end) return 0;
    size_t left=range_end-range_at;
    const unsigned char *p=range_input+range_at;
    if (left<11 || number(p,2)!=2) return 0;
    size_t k=number(p+2,4);
    if (!k || k>sizeof base_key || k>left-10) return 0;
    size_t v=number(p+6+k,4);
    if (v>sizeof base_value || v>left-10-k) return 0;
    memcpy(base_key,p+6,k);
    memcpy(base_value,p+10+k,v);
    base_key_size=k;
    base_value_size=v;
    range_at+=10+k+v;
    return 1;
}
static int base_next(void) {
    if ((!range_received || follow==FOLLOW_INDEX ||
         (writer_view && statement==UPDATE_K)) && buffered_pair()) return 1;
    unsigned char h[4];
    if (!range_read(h,2)) return -1;
    if (number(h,2)==65535) {
        if (expect_park) {
            unsigned char event;
            if (!range_read(&event,1) || event!=VIEW_PARK || range_at!=range_end) return -1;
            expect_park=0;
            parked_view=1;
        }
        // sql_last_index_seek checks the number of matches before
        // permitting any buffered bytes to form the second response.
        if (follow==FOLLOW_OUTER) follow=FOLLOW_NONE; // empty outer point
        if (follow!=FOLLOW_INDEX && follow!=FOLLOW_INNER && range_at!=range_end) return -1;
        range_received=0;
        complete_catalog();
        return 0;
    }
    if (number(h,2)!=2 || !range_read(h,4)) return -1;
    base_key_size=number(h,4);
    if (!base_key_size || base_key_size>sizeof base_key || !range_read(base_key,base_key_size) ||
        !range_read(h,4)) return -1;
    base_value_size=number(h,4);
    if (base_value_size>sizeof base_value || !range_read(base_value,base_value_size)) return -1;
    return 1;
}

// A smaller send buffer exposes expressions before the reader has validated
// an entire output batch. On evaluation failure, check only the remainder of
// the affected batch or the COPY trailer. Never request another range.
static int check_failed_range(void) {
    if (!reusable_view || !range_received) return 0;
    uint64_t consumed=range_received-(range_end-range_at);
    if (!consumed) return INTERNAL;
    failed_limit=((consumed-1)/VIEW_BATCH_BYTES+1)*VIEW_BATCH_BYTES;
    failed_status=INTERNAL;
    int error=0;
    while (range_received<failed_limit) {
        if (expired()) { error=TX_TIMEOUT; break; }
        if (poll_client()) { error=CANCELLED; break; }
        int found=base_next();
        if (found<0) error=failed_status;
        if (found<=0) break;
    }
    failed_limit=0;
    return error;
}
