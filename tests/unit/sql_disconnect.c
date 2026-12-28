// Exercise the real AF_UNIX channel and inject interruptions into each check.
#include <assert.h>
#include <errno.h>
#include <poll.h>
#include <sys/socket.h>

static int header_read, header_wait, split, interrupted, timeout_read;
static int peeks, polls, interrupt_peek, interrupt_poll, events;
static ssize_t probe_recv(int fd,void *buf,size_t size,int flags) {
    if (!(flags&MSG_PEEK)) {
        if (!flags) {
            ++header_read;
            if (interrupted) { interrupted=0; errno=EINTR; return -1; }
            if (timeout_read) { errno=EAGAIN; return -1; }
            if (split && size>1) size=1;
        } else assert(flags==MSG_DONTWAIT);
        return recv(fd,buf,size,flags);
    }
    ++peeks;
    assert(flags==(MSG_PEEK|MSG_DONTWAIT) && size==1);
    if (interrupt_peek) { interrupt_peek=0; errno=EINTR; return -1; }
    return recv(fd,buf,size,flags);
}
static int probe_poll(struct pollfd *p,nfds_t n,int timeout) {
    if (timeout>0) {
        assert(n==1 && timeout<=60000);
        ++header_wait;
        return poll(p,n,timeout);
    }
    ++polls;
    assert(n==1 && !timeout);
    if (interrupt_poll) { interrupt_poll=0; errno=EINTR; return -1; }
    if (events<0) { errno=EIO; return -1; }
    if (events) { p->revents=events; return 1; }
    return poll(p,n,timeout);
}
#define recv probe_recv
#define poll probe_poll
#include "src/sql/session.c"
#undef poll
#undef recv

static void timed_frame(void) {
    int pair[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,pair));
    channel=pair[0];
    channel_timed=1;
    tx=ACTIVE;
    char input[4];
    for (int test=0;test<5;++test) {
        deadline=now_ms()+(test==1 ? 5000 : 300000);
        interrupted=test==2;
        split=test==3;
        header_read=header_wait=0;
        assert(write(pair[1],"next",4)==4 && transfer(channel,input,4,0));
        assert(!memcmp(input,"next",4));
        assert(header_read==(test!=1) && header_wait==(test==1 || test==2));
    }
    timeout_read=1;
    assert(!transfer(channel,input,4,0));
    timeout_read=0;
    assert(!shutdown(pair[1],SHUT_WR));
    assert(!transfer(channel,input,4,0));
    assert(!close(pair[0]) && !close(pair[1]));
    channel_timed=0;
    channel=-1;
    tx=IDLE;
}

int main(void) {
    timed_frame();
    int pair[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,pair));
    channel=pair[0];
    query_deadline=(QueryDeadline){.ms=1};
    assert(sql_poll_query()==TX_TIMEOUT && !peeks && !polls);
    query_deadline=(QueryDeadline){0};
    interrupt_peek=1;
    assert(!sql_poll_query() && peeks==2 && !polls);
    assert(write(pair[1],"next",4)==4);
    interrupt_poll=1;
    assert(!sql_poll_query() && polls==2);
    assert(!sql_poll_query() && polls==3);
    int failures[]={POLLIN|POLLHUP,POLLERR,POLLNVAL,-1};
    for (size_t i=0;i<sizeof failures/sizeof *failures;++i) {
        events=failures[i];
        assert(sql_poll_query()==CANCELLED);
    }
    events=0;
    char bytes[4];
    assert(read(channel,bytes,4)==4 && !memcmp(bytes,"next",4));
    assert(!sql_poll_query());
    assert(!shutdown(pair[1],SHUT_WR));
    assert(sql_poll_query()==CANCELLED);
    assert(!close(pair[1]));
    assert(sql_poll_query()==CANCELLED);
    assert(!close(channel));
    assert(sql_poll_query()==CANCELLED);
    return 0;
}
