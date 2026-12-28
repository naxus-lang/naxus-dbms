// Feed the actual writer decoder fragmented internal headers. The byte
// after the declared length always belongs to the payload, even at EOF.
#include <assert.h>
#include <errno.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static unsigned char bytes_in[5+31+2*256];
static int testing_range;
static size_t available_in, consumed_in, fragment_in, attempts_in;
static ssize_t source(int fd,void *out,size_t n) {
    assert(fd==0 && consumed_in+n<=(testing_range ? sizeof bytes_in : 29));
    if (!attempts_in++) { errno=EINTR; return -1; }
    if (fragment_in && !consumed_in && n>fragment_in) n=fragment_in;
    if (n>available_in-consumed_in) n=available_in-consumed_in;
    memcpy(out,bytes_in+consumed_in,n);
    consumed_in+=n;
    return (ssize_t)n;
}
#define read source
#include "src/platform/common/io.c"
#undef read

static U until;
static U decode(void) {
    size_t have;
    unsigned char event;
    attempts_in=consumed_in=0;
    if (!receive_view_event(&event,1,&have)) return 0;
    assert(event==bytes_in[0]);
    if (event==VIEW_PARK) return 1;
    if (event==VIEW_WRITER_POINT) return receive_writer_point(have);
    if (event==4) return receive_writer_range(have);
    assert(event==VIEW_COMMIT || event==VIEW_COMMIT_ROWS);
    return receive_commit_header(&until,have);
}

static void reject(size_t available,int code) {
    pid_t pid=fork();
    assert(pid>=0);
    if (!pid) {
        fragment_in=0;
        available_in=available;
        decode();
        _exit(99);
    }
    int status;
    assert(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==code);
}

static void check_range(size_t n,size_t bytes,int bad) {
    testing_range=1;
    memset(bytes_in,36,sizeof bytes_in);
    bytes_in[0]=4;
    pack(bytes_in+1,4,n);
    available_in=1+bytes;
    if (bad) { reject(available_in,2); return; }
    for (fragment_in=0;fragment_in<available_in;++fragment_in) {
        assert(decode()==n && consumed_in==available_in);
        assert(!memcmp(wire-5,bytes_in,available_in));
        if (!fragment_in) assert(attempts_in==3);
    }
}

static void check_point(void) {
    testing_range=1;
    bytes_in[0]=VIEW_WRITER_POINT;
    bytes_in[1]=0x20;
    pack(bytes_in+2,4,44);
    pack(bytes_in+6,4,0xffffffff);
    available_in=10;
    for (fragment_in=0;fragment_in<10;fragment_in++) {
        assert(decode()==VIEW_POINT && consumed_in==10);
        if (!fragment_in) assert(attempts_in==2);
        assert(!memcmp(wire,"PGCOPY\n\377\r\n\0\0\0\0\0\0\0\0\0",19));
        assert(unpack(wire+19,2)==2 && unpack(wire+21,4)==9);
        assert(!memcmp(wire+25,bytes_in+1,9) && !memcmp(wire+21,wire+34,13));
        assert(unpack(wire+47,2)==65535);
    }
    for (size_t n=1;n<10;++n) reject(n,2);
    reject(11,2);
    bytes_in[1]=0x30;
    reject(10,2);
    bytes_in[1]=0x20;
    pack(bytes_in+2,4,0);
    reject(10,2);
}

static void grouped_input(void) {
    active=generations;
    group=wire;
    group_bytes=56;
    pack(group,4,2);
    for (unsigned i=0;i<2;++i) {
        unsigned off=4+i*26;
        group[off]=6;
        pack(group+off+1,4,21);
        memset(group+off+5,41+i,21);
    }
    unsigned char copy[56],data[21];
    memcpy(copy,group,sizeof copy);
    group_at=4;
    group_left=2;
    assert(group_next()==6 && active->insert_only);
    consumed=0;
    assert(wal_input(data)==21 && !memcmp(data,copy+9,21));
    assert(group_next()==6 && active->insert_only);
    consumed=0;
    assert(wal_input(data)==21 && !memcmp(data,copy+35,21));
    assert(!memcmp(wire,copy,sizeof copy));
    for (int i=0;i<3;++i) {
        group[4]=i==0 ? 7 : 6;
        group[30]=i==1 ? 8 : 6;
        group_at=4;
        group_left=2;
        recovering=i==2;
        group_next();
        group_next();
        assert(!active->insert_only);
    }
    recovering=0;
    group=NULL;
    operation_input=NULL;
    active=NULL;
}

int main(void) {
    grouped_input();
    available_in=0;
    assert(!decode());
    bytes_in[0]=VIEW_PARK;
    available_in=1;
    assert(decode()==1);
    reject(2,2);
    U deadline_value=0x0123456789abcdefULL;
    token=91;
    seq=56;
    pack(bytes_in+1,8,deadline_value);
    pack(bytes_in+9,8,token);
    pack(bytes_in+17,8,seq);
    pack(bytes_in+25,4,WIRE);
    available_in=30;
    for (int rows=0;rows<2;rows++) {
        bytes_in[0]=rows ? VIEW_COMMIT_ROWS : VIEW_COMMIT;
        for (fragment_in=0;fragment_in<29;++fragment_in) {
            until=0;
            assert(decode()==WIRE);
            assert(until==deadline_value && consumed_in==29);
            if (!fragment_in) assert(attempts_in==2);
        }
        for (size_t n=1;n<29;n++) reject(n,2);
    }
    pack(bytes_in+25,4,WIRE+1);
    reject(30,6);
    bytes_in[24]^=1;
    reject(25,10);
    reject(29,10);
    bytes_in[24]^=1;
    bytes_in[9]^=1;
    reject(25,10);
    check_point();
    check_range(33,37,0);
    check_range(49,53,0);
    check_range(VIEW_REQUEST-5,VIEW_REQUEST-1,0);
    check_range(49,0,1);
    check_range(49,3,1);
    check_range(32,36,1);
    check_range(49,52,1);
    check_range(49,54,1);
    check_range(VIEW_REQUEST-4,4,1);
    return 0;
}
