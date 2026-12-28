// Exercise the real worker setup, request framing and reap without opening a DB.
#include <assert.h>
#include <errno.h>
#include <unistd.h>
#include <sys/mman.h>

static int no_mapping;
static void *map_reply(void *p,size_t n,int prot,int flags,int fd,off_t off) {
    if (no_mapping) { errno=ENOMEM; return MAP_FAILED; }
    return mmap(p,n,prot,flags,fd,off);
}

enum { NO_FAULT, FAIL_REPLY, FAIL_REQUEST, FAIL_FORK };
static int fault, pipe_calls, opened_fds[4], tracked;
static int probe_pipe(int ends[2]) {
    if (++pipe_calls==fault) { errno=EMFILE; return -1; }
    if (pipe(ends)) return -1;
    if (fault) {
        assert(tracked<=2);
        opened_fds[tracked++]=ends[0];
        opened_fds[tracked++]=ends[1];
    }
    return 0;
}
static pid_t probe_fork(void) {
    if (fault==FAIL_FORK) { errno=EAGAIN; return -1; }
    return fork();
}
#include <json-c/json.h>
static int array_failure;
static struct json_object *result_array(int n) {
    if (array_failure && !--array_failure) return NULL;
    return json_object_new_array_ext(n);
}
#define json_object_new_array_ext result_array
#define mmap map_reply
#define pipe probe_pipe
#define fork probe_fork
#include "src/sql/session.c"
#undef fork
#undef pipe
#undef mmap
#undef json_object_new_array_ext

static void closed_fd(int fd) {
    assert(fd>=0 && fcntl(fd,F_GETFD)<0 && errno==EBADF);
}

static void creation_errors(void) {
    for (fault=FAIL_REPLY;fault<=FAIL_FORK;fault++) {
        pipe_calls=tracked=0;
        assert(start_engine(1)==INTERNAL);
        assert(link_fd<0 && reader_input<0 && !reap());
        assert(tracked==2*(fault-1));
        for (int i=0;i<tracked;i++) closed_fd(opened_fds[i]);
    }
    fault=NO_FAULT;
}

static void collected(void) {
    int in=reader_input, out=link_fd, writer=writer_input;
    assert(!reap() && link_fd==-1 && reader_input==-1 && writer_input==-1);
    if (writer>=0) closed_fd(writer);
    closed_fd(out);
    if (in>=0) closed_fd(in);
    assert(waitpid(engine,NULL,WNOHANG)==-1 && errno==ECHILD);
    assert(!reap());
}

enum { EMPTY_POINT, REFUSED, EXTRA, TRUNCATED, BROKEN_INPUT, BLOCKED_OUTPUT };

static void fake_reader(int kind) {
    unsigned char data[VIEW_REQUEST], k[9], expected[49], event;
    size_t n=0;
    if (kind==BROKEN_INPUT) {
        // Ensure the parent has no other copy of the read end.
        assert(!close(STDIN_FILENO));
        event=1;
        assert(transfer(STDOUT_FILENO,&event,1,1));
        _exit(0);
    }
    if (kind==BLOCKED_OUTPUT) {
        unsigned char bytes[16384]={0};
        while (transfer(STDOUT_FILENO,bytes,sizeof bytes,1)) {}
        _exit(errno==EPIPE ? 0 : 7);
    }
    assert(read_resume(data,&n)==VIEW_RESUME && !n);
    event=VIEW_RESUME;
    assert(transfer(STDOUT_FILENO,&event,1,1));
    row_key(k,9);
    assert(tuple(expected,k,9,k,9)==sizeof expected);
    for (int i=0;i<(kind==EMPTY_POINT ? 2 : 1);i++) {
        assert(read_resume(data,&n)==VIEW_LAST_POINT && n==sizeof expected);
        assert(!memcmp(data+5,expected,n));
        if (kind==REFUSED || kind==EXTRA) {
            unsigned char refusal[]={VIEW_STALE,VIEW_PARK};
            assert(transfer(STDOUT_FILENO,refusal,kind==EXTRA ? 2 : 1,1));
            _exit(0);
        }
        memcpy(data,header,sizeof header);
        encode(data+sizeof header,2,65535);
        data[sizeof header+2]=VIEW_PARK;
        assert(transfer(STDOUT_FILENO,data,sizeof header+2+(kind!=TRUNCATED),1));
        if (kind==TRUNCATED) _exit(0);
    }
    // reap must close the write end before waiting. No extra request.
    assert(!read_resume(data,&n));
    _exit(0);
}

static void exchange_view(int use_pipes,int kind) {
    protocol=5;
    statement=SELECT_K;
    table_id=1;
    reusable_view=1;
    pipe_calls=0;
    int result=start_engine(use_pipes);
    if (!result) fake_reader(kind);
    assert(result==1 && engine>0 && link_fd>=0);
    if (use_pipes) {
        assert(pipe_calls==2 && reader_input>2 && link_fd>2 && reader_input!=link_fd);
        assert(fcntl(reader_input,F_GETFD)==FD_CLOEXEC);
        assert(fcntl(link_fd,F_GETFD)==FD_CLOEXEC);
    } else {
        int type=0;
        socklen_t size=sizeof type;
        assert(!pipe_calls && reader_input==-1 && view_request_fd()==link_fd);
        assert(!getsockopt(link_fd,SOL_SOCKET,SO_TYPE,&type,&size) && type==SOCK_STREAM);
    }
    if (kind==BROKEN_INPUT || kind==BLOCKED_OUTPUT) {
        unsigned char first;
        assert(transfer(link_fd,&first,1,0));
        if (kind==BROKEN_INPUT) assert(view_event(VIEW_RESUME)==INTERNAL && errno==EPIPE);
        collected();
        return;
    }
    assert(view_event(VIEW_RESUME)==1);
    for (int i=0;i<(kind==EMPTY_POINT ? 2 : 1);i++) {
        parked_view=has_snapshot=0;
        view_state=VIEW_PENDING;
        if (kind==REFUSED || kind==EXTRA) {
            assert(sql_last_point(9)==INTERNAL && !has_snapshot);
            assert(sql_confirm_view()==(kind==EXTRA ? INTERNAL : 0));
        } else {
            assert(!sql_last_point(9) && has_snapshot && expect_park);
            if (kind==TRUNCATED) {
                assert(sql_row()==INTERNAL && !parked_view);
            } else {
                assert(!sql_row() && parked_view && !expect_park && !range_received);
                assert(sql_confirm_view()==1 && !finish_view(0));
            }
        }
    }
    collected();
}

enum { SAME, CHANGED_TEXT, OTHER_ROLE, OTHER_SEQ, OTHER_TX, PREVIEW, OTHER_WORKER,
       STALE_ONLY, EXTRA_REPLY, WRONG_KEY, UNCLAIMED, FAIL_COLUMNS, FAIL_ROWS, NO_MORE_INPUT };
static void two_ranges(int kind) {
    unsigned char data[VIEW_REQUEST],a[9],b[9],expected[49];
    row_key(a,7);
    row_key(b,9);
    assert(tuple(expected,a,9,b,9)==sizeof expected);
    for (int i=0;i<2;++i) {
        size_t n;
        if (i && kind> SAME && kind<=OTHER_WORKER) break;
        assert(read_resume(data,&n)==VIEW_LAST_RANGE && n==sizeof expected);
        assert(!memcmp(data+5,expected,n));
        if (i && (kind==STALE_ONLY || kind==EXTRA_REPLY)) {
            unsigned char refusal[2]={VIEW_STALE,VIEW_PARK};
            assert(transfer(1,refusal,kind==STALE_ONLY ? 1 : 2,1));
            _exit(0);
        }
        if (i && (kind==WRONG_KEY || kind==UNCLAIMED || kind==FAIL_COLUMNS || kind==FAIL_ROWS)) {
            unsigned char payload[16384]={0};
            while (transfer(1,payload,sizeof payload,1)) {}
            assert(errno==EPIPE);
            break;
        }
        if (!i && kind==NO_MORE_INPUT) close(0);
        memcpy(data,header,sizeof header);
        encode(data+sizeof header,2,65535);
        data[sizeof header+2]=VIEW_PARK;
        assert(transfer(1,data,sizeof header+3,1));
        if (!i && kind==NO_MORE_INPUT) _exit(0);
    }
    size_t n=0;
    assert(!read_resume(data,&n)); // No duplicate range or extra resume.
    _exit(0);
}
static void ahead_case(int kind) {
    const char *text="select count(*) from t where k>=7 and k<=9";
    protocol=5;
    statement=SELECT_K;
    role=1;
    table_id=1;
    reusable_view=1;
    has_snapshot=0;
    db_token=70;
    base_seq=8;
    int status=start_engine(1);
    if (!status) two_ranges(kind);
    assert(status==1);
    view_state=VIEW_PENDING;
    request=json_object_new_object();
    put(request,"sql",str(text));
    assert(!sql_last_range(7,9) && !sql_row() && has_snapshot && parked_view);
    assert(!finish_view(0) && ahead.phase==RANGE_PROPOSED);
    json_object_put(request);
    request=NULL;
    complete_read_ahead(1);
    assert(ahead.phase==RANGE_READY);
    has_snapshot=0;
    if (kind==OTHER_ROLE) ++role;
    if (kind==OTHER_SEQ) ++base_seq;
    if (kind==OTHER_TX) tx=ACTIVE;
    if (kind==PREVIEW) isolated=1;
    if (kind==OTHER_WORKER) ++ahead.worker;
    start_read_ahead(kind==CHANGED_TEXT ? "select count(*) from t where k>=7 and k<=9 " : text,0);
    tx=IDLE;
    isolated=0;
    if (kind>SAME && kind<=OTHER_WORKER) {
        assert(!ahead.text && ahead.phase==RANGE_NONE);
    } else {
        assert(ahead.phase==RANGE_SENT && !has_snapshot && !expect_park);
        if (kind==FAIL_COLUMNS || kind==FAIL_ROWS) {
            int in=reader_input,out=link_fd;
            request=json_object_new_object();
            put(request,"sql",json_object_get(ahead.text));
            array_failure=kind==FAIL_COLUMNS ? 1 : 2;
            assert(!range_output() && !array_failure);
            assert(!request && !columns && !rows && !ahead.text && ahead.phase==RANGE_NONE);
            assert(link_fd<0 && reader_input<0 && !parked_view);
            closed_fd(in);
            closed_fd(out);
            assert(waitpid(engine,NULL,WNOHANG)==-1 && errno==ECHILD);
            return;
        }
        if (kind==NO_MORE_INPUT) {
            assert(view_state==VIEW_BROKEN && sql_confirm_view()==INTERNAL);
        } else {
            parked_view=0;
            view_state=VIEW_PENDING;
            unsigned char byte;
            assert(!range_read(&byte,1) && !range_received);
            if (kind==UNCLAIMED) {
                assert(sql_confirm_view()==1 && finish_view(0)==INTERNAL);
                assert(!ahead.text && link_fd<0);
                return;
            }
            if (kind==SAME) {
                assert(!sql_last_range(7,9) && !sql_row() && has_snapshot && parked_view);
                assert(!finish_view(0));
            } else {
                assert(sql_last_range(7,kind==WRONG_KEY ? 10 : 9)==INTERNAL && !has_snapshot);
                assert(sql_confirm_view()==(kind==STALE_ONLY ? 0 : INTERNAL));
            }
        }
    }
    collected();
    assert(!ahead.text && ahead.phase==RANGE_NONE);
}

static void index_hint(void) {
    unsigned char buf[INDEX_FRAME];
    IndexKey a=entry(37,(Field){.biased=11},0);
    IndexKey b=entry(37,(Field){.biased=11},UINT32_MAX);
    buf[0]=VIEW_FOLLOW;
    size_t n=tuple(buf+5,a.b,14,b.b,14);
    buf[n+5]=0x20;
    encode(buf+n+6,4,9);
    n+=VIEW_PREFIX;
    encode(buf+1,4,n);
    assert(n+5==sizeof buf && index_equality(buf,n+5));
    for (size_t i=0;i<sizeof buf;++i) assert(!index_equality(buf,i));
    for (size_t i=INDEX_LOW-6;i<INDEX_LOW+8;++i) {
        buf[i]^=1;
        assert(!index_equality(buf,n+5));
        buf[i]^=1;
    }
    buf[INDEX_LOW-1]=buf[INDEX_HIGH-1]=1;
    assert(!index_equality(buf,n+5));
    buf[INDEX_LOW-1]=buf[INDEX_HIGH-1]=0;
    // Every byte including the two PK suffixes and both key lengths
    // must agree with the actual request before reading any response.
    ahead.phase=RANGE_SENT;
    ahead.length=sizeof buf;
    memcpy(ahead.frame,buf,sizeof buf);
    protocol=5;
    statement=SELECT_K;
    reusable_view=role=ahead.access=1;
    ahead.token=db_token;
    ahead.worker=engine;
    ahead.seq=base_seq;
    assert(same_reader() && !submit_range(buf,sizeof buf-1,1));
    assert(!submit_range(buf,sizeof buf,0));
    for (size_t i=0;i<sizeof buf;++i) {
        buf[i]^=1;
        assert(!submit_range(buf,sizeof buf,1) && ahead.phase==RANGE_SENT);
        buf[i]^=1;
    }
    assert(submit_range(buf,sizeof buf,1) && ahead.phase==RANGE_PROPOSED);
    forget_range();
    reusable_view=role=protocol=statement=0;
}

// Exercise both outcomes of the handoff with real inherited memory.
// Synchronize the simulated producer without mixing in a second reply.
static void point_handoff(int late) {
    assert(!point_reply && !point_waiting);
    writer_view=1;
    unsigned char k[9]={0x20,0,0,0,9,0,1,0,0},v[VIEW_POINT_CAP-40]={22};
    unsigned char expected[VIEW_POINT_CAP];
    size_t n=tuple(expected,k,9,v,sizeof v);
    assert(n==sizeof expected);
    int rc=start_engine(1);
    unsigned char byte=1;
    assert(point_reply);
    if (!rc) {
        assert(transfer(0,&byte,1,0));
        unsigned char *p=sql_point_offer();
        assert(p);
        memcpy(p,expected,n);
        if (late) {
            if (late==1) assert(transfer(1,&byte,1,1) && transfer(0,&byte,1,0));
            assert(!sql_point_publish(n));
        } else {
            assert(sql_point_publish(n));
            assert(transfer(1,&byte,1,1));
        }
        _exit(0);
    }
    assert(rc==1);
    offer_point();
    if (late!=2) assert(transfer(writer_input,&byte,1,1) && transfer(link_fd,&byte,1,0));
    else point_started=0; // parent withdraws before the child even receives the key
    assert(!take_point(k) && !point_waiting);
    if (late) {
        assert(!range_end && transfer(writer_input,&byte,1,1));
    } else assert(range_end==n && range_received==n);
    unsigned char got[VIEW_POINT_CAP];
    assert(range_read(got,n) && !memcmp(got,expected,n));
    assert(!read(link_fd,&byte,1));
    collected();
    assert(!point_reply);
}
static void point_limits(void) {
    unsigned char k[9]={0x20,0,0,0,1},other[9]={0x20,0,0,0,2};
    open_point_reply();
    assert(point_reply && atomic_load(&point_reply->state)==POINT_PIPE);
    for (int i=0;i<8;i++) {
        offer_point();
        unsigned char *p=sql_point_offer();
        assert(p && atomic_load(&point_reply->state)==POINT_READING && !sql_point_offer());
        size_t n=tuple(p,k,9,k,9);
        if (!i) { n=21;encode(p+19,2,65535); }
        if (i==1) --n;
        if (i==2) ++p[0];
        if (i==3) ++p[37];
        if (i==4) ++p[25];
        assert(sql_point_publish(n));
        if (i==6) point_reply->length=VIEW_POINT_CAP+1;
        if (i==7) point_reply->length=0;
        assert(take_point(i==5 ? other : k)==(i ? INTERNAL : 0));
        if (!i) { range_at=19; assert(!base_next() && range_at==range_end); }
        range_at=range_end=0;
    }
    offer_point();
    tx=ACTIVE;
    deadline=now_ms();
    assert(take_point(k)==TX_TIMEOUT && !point_waiting);
    tx=IDLE;
    assert(sql_release()==INTERNAL && !point_reply);
    open_point_reply();
    offer_point();
    point_started=point_now()-1000000;
    assert(!take_point(k) && atomic_load(&point_reply->state)==POINT_PIPE);
    finish_point_wait();
    assert(point_skip==1 && !point_waiting);
    point_skip=0;
    tx=ACTIVE;
    visible=0;
    deadline=now_ms()+60000;
    offer_point();
    point_started=point_now()-1000000;
    assert(!take_point(k) && !point_waiting);
    finish_point_wait();
    assert(!point_skip && !point_started);
    visible=1;
    offer_point();
    point_started=point_now()-1000000;
    assert(!take_point(k));
    finish_point_wait();
    assert(point_skip && !point_started);
    visible=0;
    tx=IDLE;
    offer_point();
    assert(!point_waiting && !point_skip && atomic_load(&point_reply->state)==POINT_PIPE);
    offer_point();
    assert(point_waiting && sql_point_offer());
    point_started=point_now()-1000000;
    assert(!take_point(k) && !point_started && !point_waiting && !point_skip);
    assert(atomic_load(&point_reply->state)==POINT_PIPE);
    offer_point();
    assert(sql_point_offer());
    assert(sql_release()==INTERNAL && !point_reply && !point_waiting);
}

// A failed optional allocation preserves the original transport. A
// writer that exits before publication leaves no usable data behind.
static void point_interruption(int unmapped) {
    no_mapping=unmapped;
    writer_view=1;
    unsigned char key[9]={0x20,0,0,0,2},byte=1;
    int rc=start_engine(1);
    assert(!!point_reply==!unmapped);
    if (!rc) {
        assert(transfer(0,&byte,1,0));
        if (unmapped) {
            assert(!sql_point_offer() && transfer(1,&byte,1,1));
        }
        _exit(0);
    }
    assert(rc==1);
    offer_point();
    assert(transfer(writer_input,&byte,1,1));
    if (unmapped) assert(!point_waiting && transfer(link_fd,&byte,1,0));
    else assert(point_waiting && !take_point(key) && !range_received);
    assert(!read(link_fd,&byte,1));
    collected();
    assert(!point_reply && !point_waiting);
    no_mapping=0;
}
// Only a matching, revalidated, fully received primary point
// can supply the next generation. Never send a second point.
static void resumed_point(int fault) {
    unsigned char key[9]={0x20,0,0,0,3,0x80,0,0,8};
    const char *text="update t set v=2 where k=8";
    writer_view=parked_view=1;
    tx=IDLE;
    next_batch_event=VIEW_EDIT;
    protocol=5;
    role=2;
    base_seq=6;
    db_token=70;
    encode(version,8,db_token);
    encode(version+8,8,7);
    int rc=start_engine(1);
    if (!rc) {
        unsigned char buf[VIEW_REQUEST];
        size_t n=0;
        int event=read_resume(buf,&n);
        if (fault>=5) { assert(!event); _exit(0); }
        assert(event==VIEW_WRITER_POINT && n==9 && !memcmp(buf+1,key,9));
        if (fault==1 || fault==2) {
            unsigned char stale[]={VIEW_STALE,2};
            assert(transfer(1,stale,fault,1));
        } else if (!fault) {
            size_t size=tuple(buf,key,9,key,9);
            assert(transfer(1,buf,size,1));
        }
        close(STDOUT_FILENO);
        assert(!read_resume(buf,&n));
        _exit(0);
    }
    assert(rc==1);
    prepare_statement(text,0,NULL);
    ahead.text=str(text);
    ahead.digits=(RangeDigits){strlen(text)-1,strlen(text),strlen(text)-1,strlen(text)};
    ahead.length=PRIMARY_FRAME;
    ahead.frame[0]=VIEW_EDIT_RANGE;
    encode(ahead.frame+1,4,tuple(ahead.frame+5,key,9,key,9));
    ahead.worker=engine;
    ahead.access=role;
    ahead.seq=7;
    ahead.token=db_token;
    ahead.phase=RANGE_READY;
    if (fault==5) ++ahead.seq;
    if (fault==6) ++role;
    if (fault==7) ++ahead.token;
    if (fault==8) next_batch_event=0;
    start_read_ahead(text,0);
    if (fault>=5) assert(ahead.phase==RANGE_NONE && !point_waiting);
    else {
        assert(ahead.phase==RANGE_SENT && !point_waiting && resume_update());
        if (fault==4) {
            assert(sql_confirm_view()==1 && finish_view(0)==INTERNAL && !point_reply);
            return;
        }
        parked_view=next_batch_event=0;
        view_state=VIEW_PENDING;
        sql_range_literals(strlen(text)-1,strlen(text)-1);
        if (fault==3) ++key[8];
        int code=base_range(key,9,key,9);
        if (!fault) {
            assert(!code && has_snapshot && base_seq==7 && !point_waiting);
            assert(range_at==19 && base_next()==1 && !memcmp(base_value,key,9) && !base_next());
        } else {
            assert(code==INTERNAL && !has_snapshot && base_seq==6 && !staged);
            assert(sql_confirm_view()==(fault==1 ? 0 : INTERNAL));
        }
    }
    collected();
}

static void control_ack(void) {
    unsigned char event=VIEW_PARK;
    clear_changes();
    protocol=5;
    writer_view=1;
    statement=ROLLBACK_K;
    tx=ACTIVE;
    parked_view=0;
    int rc=start_engine(1);
    if (!rc) {
        unsigned char msg;
        assert(transfer(0,&msg,1,0) && msg==event);
        assert(!share_park(VIEW_STALE) && !share_park(VIEW_COMMIT));
        assert(!share_park(VIEW_RESUME) && !share_park(VIEW_BEGIN));
        assert(share_park(msg) && !share_park(msg));
        assert(transfer(1,&msg,1,1));
        assert(transfer(0,&msg,1,0) && msg==event);
        assert(!share_park(msg) && transfer(1,&msg,1,1));
        assert(!read(0,&msg,1));
        _exit(0);
    }
    assert(rc==1);
    uint64_t start=offer_park();
    unsigned char byte;
    assert(start && transfer(writer_input,&event,1,1) && transfer(link_fd,&byte,1,0));
    assert(take_park(start)==1 && atomic_load(&point_reply->state)==POINT_PIPE);
    assert(offer_park());
    assert(!take_park(point_now()-1000000));
    assert(transfer(writer_input,&event,1,1) && transfer(link_fd,&byte,1,0) && byte==event);
    assert(!offer_park() && atomic_load(&point_reply->state)==POINT_PIPE);
    collected();
    sql_reset();
}
int main(void) {
    index_hint();
    assert(signal(SIGPIPE,SIG_IGN)!=SIG_ERR);
    data_fd=open(".",O_RDONLY|O_DIRECTORY);
    assert(data_fd>=0);
    writer_view=1;
    creation_errors();
    assert(!point_reply);
    point_limits();
    point_interruption(0);
    point_interruption(1);
    point_handoff(0);
    point_handoff(1);
    point_handoff(2);
    control_ack();
    for (int i=0;i<=8;i++) resumed_point(i);
    for (int i=SAME;i<=NO_MORE_INPUT;++i) ahead_case(i);
    exchange_view(0,EMPTY_POINT);
    for (int i=EMPTY_POINT;i<=BLOCKED_OUTPUT;i++) exchange_view(1,i);
    for (int i=BROKEN_INPUT;i<=BLOCKED_OUTPUT;i++) {
        writer_view=1;
        int rc=start_engine(1);
        if (!rc) fake_reader(i);
        assert(rc==1 && reader_input==-1 && writer_input>2 && writer_input==view_request_fd());
        assert(fcntl(writer_input,F_GETFD)==FD_CLOEXEC);
        unsigned char first;
        assert(transfer(link_fd,&first,1,0));
        if (i==BROKEN_INPUT) assert(view_event(VIEW_RESUME)==INTERNAL && errno==EPIPE);
        collected();
    }
    pid_t child=fork();
    assert(child>=0);
    if (!child) {
        if (data_fd<3) data_fd=fcntl(data_fd,F_DUPFD_CLOEXEC,3);
        assert(data_fd>=3);
        close(0);
        close(1);
        exchange_view(1,EMPTY_POINT);
        _exit(0);
    }
    int status;
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && !WEXITSTATUS(status));
    assert(!close(data_fd));
    return 0;
}
