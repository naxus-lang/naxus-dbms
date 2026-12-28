// Drive the CLI's real frame reader without sleeping for the socket timeout.
#include <assert.h>
#include <errno.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

static unsigned long long elapsed;
static int reads_done, waits, test_case, sending;

static ssize_t active_io(int fd,void *buf,size_t size,int flags,int writing) {
    assert(fd==97 && flags==MSG_DONTWAIT && writing==sending);
    ++reads_done;
    if (test_case==9) { errno=EAGAIN; return -1; }
    if (test_case==10) return 0;
    if (reads_done==2) { errno=EINTR; return -1; }
    if (reads_done==3) { errno=EWOULDBLOCK; return -1; }
    assert(reads_done==1 || reads_done==4);
    assert(size==(reads_done==1 ? 2 : 1));
    char c=size==2 ? 'a' : 'b';
    if (writing) assert(*(char *)buf==c);
    else *(char *)buf=c;
    return 1;
}
static unsigned char captured[1029];
static size_t sent,body_size;
static ssize_t send_probe(int fd,const void *buf,size_t size,int flags) {
    if (test_case>=11) {
        assert(fd==97 && flags==MSG_DONTWAIT && sent+size<=body_size+4);
        if (!sent) {
            assert(size==(body_size==1024 ? 1028 : 4));
            size=2;
            if (test_case==12) elapsed=100;
        }
        memcpy(captured+sent,buf,size);
        sent+=size;
        return (ssize_t)size;
    }
    return active_io(fd,(void *)buf,size,flags,1);
}

#ifdef __APPLE__
static unsigned long long clock_ns_probe(clockid_t id) {
    assert(id==CLOCK_MONOTONIC);
    return elapsed*1000000+999999;
}
#else
static int clock_probe(clockid_t id, struct timespec *out) {
    assert(id==CLOCK_MONOTONIC);
    out->tv_sec=elapsed/1000;
    out->tv_nsec=(elapsed%1000)*1000000;
    return 0;
}
#endif

static ssize_t receive_probe(int fd,void *buf,size_t size,int flags) {
    if (test_case>=8) return active_io(fd,buf,size,flags,0);
    assert(fd==97 && flags==MSG_DONTWAIT && size);
    ++reads_done;
    if (test_case==1) {
        if (reads_done==1) { ((char *)buf)[0]='a'; return 1; }
        if (reads_done==2) { errno=EINTR; return -1; }
        if (waits>=3) { assert(size==1); ((char *)buf)[0]='b'; return 1; }
    }
    if (test_case==2 && waits) return 0;
    if (test_case==3) { errno=ECONNRESET; return -1; }
    // Data can arrive between poll returning and the CLI running again.
    if (test_case>=6 && elapsed>=309999) {
        assert(size==2);
        ((char *)buf)[0]='a';
        ((char *)buf)[1]='b';
        return 2;
    }
    errno=EAGAIN;
    return -1;
}

static int poll_probe(struct pollfd *peer,nfds_t count,int ms) {
    if (test_case>=8) {
        assert(count==1 && peer->fd==97 && peer->events==(sending ? POLLOUT : POLLIN));
        assert(ms==60000-(int)elapsed);
        ++waits;
        if (waits==1) { elapsed=10; errno=EINTR; return -1; }
        assert(waits==2);
        elapsed=test_case==9 ? 60000 : 59999;
        return 1;
    }
    assert(count==1 && peer->fd==97 && peer->events==POLLIN);
    assert(ms>0 && ms<=50);
    ++waits;
    if (test_case==1 && waits==1) { errno=EINTR; return -1; }
    if (test_case==4) { errno=EIO; return -1; }
    if (test_case==7 && elapsed==309950) {
        elapsed+=49;
        peer->revents=POLLIN;
        return 1;
    }
    elapsed+=ms;
    assert(elapsed<=310000);
    return 0; // No readiness notification, even when the peer closes.
}

#ifdef __APPLE__
#define clock_gettime_nsec_np clock_ns_probe
#else
#define clock_gettime clock_probe
#endif
#define recv receive_probe
#define send send_probe
#define poll poll_probe
#include "src/sql/session.c"
#undef poll
#undef recv
#undef send
#undef clock_gettime
#undef clock_gettime_nsec_np

int main(void) {
    channel=97;
    query_deadline=(QueryDeadline){.ms=4};
    elapsed=3;
    assert(!expired());
    elapsed=4;
    assert(expired());
    query_deadline=(QueryDeadline){0};
    for (test_case=1;test_case<=7;test_case++) {
        char data[2]={0};
        elapsed=reads_done=waits=0;
        int ok=read_preview_part(data,sizeof data);
        assert(ok==(test_case==1 || test_case==7));
        if (test_case==1) assert(!memcmp(data,"ab",2) && waits==3);
        if (test_case==2) assert(waits==1 && reads_done==2);
        if (test_case==3) assert(!waits && reads_done==1);
        if (test_case==4) assert(waits==1 && reads_done==1);
        if (test_case==5) assert(elapsed==310000);
        if (test_case==6) assert(elapsed==310000 && !data[0] && !data[1]);
        if (test_case==7) assert(elapsed==309999 && !memcmp(data,"ab",2));
    }
    tx=ACTIVE;
    for (sending=0;sending<=1;++sending) {
        for (test_case=8;test_case<=10;++test_case) {
            char data[2]={0};
            if (sending) memcpy(data,"ab",2);
            elapsed=reads_done=waits=0;
            deadline=90000;
            int ok=transfer(channel,data,2,sending);
            assert(ok==(test_case==8));
            if (ok) assert(!memcmp(data,"ab",2) && reads_done==4 && waits==2);
            if (test_case==9) assert(reads_done==1 && waits==2);
            if (test_case==10) assert(reads_done==1 && !waits);
            deadline=elapsed;
            reads_done=waits=0;
            assert(!transfer(channel,data,2,sending) && !waits && !reads_done);
        }
    }
    protocol=5;
    char response_body[1025];
    memset(response_body,'x',sizeof response_body);
    for (body_size=1024;body_size<=1025;++body_size) {
        for (test_case=11;test_case<=12;++test_case) {
            elapsed=sent=0;
            deadline=100;
            assert(send_body(response_body,body_size)==(test_case==11));
            if (test_case==12) assert(sent==2);
            else {
                assert(sent==4+body_size && number(captured,4)==body_size);
                assert(!memcmp(captured+4,response_body,body_size));
            }
        }
    }
    return 0;
}
