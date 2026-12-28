// Check the real encoder on both SQL commit paths, with a short-write sink.
#include <assert.h>
#include <errno.h>
#include <string.h>
#include <unistd.h>

static unsigned char actual[29+131072], expected[29+131072];
static size_t calls, written, cut, fail_at;
static ssize_t sink(int fd,const void *buf,size_t n) {
    assert(fd==97 && n<=sizeof actual-written);
    ++calls;
    if (calls==1 && cut) { errno=EINTR; return -1; }
    if (written==fail_at) { errno=EIO; return -1; }
    if (cut && !written && n>cut) n=cut;
    memcpy(actual+written,buf,n);
    written+=n;
    return (ssize_t)n;
}
#define write sink
#include "src/sql/session.c"
#undef write

static void check(int writer,int rows,size_t bytes) {
    size_t head=writer ? 9 : 0, n=head+20+bytes;
    writer_view=writer;
    tx=rows ? ACTIVE : IDLE;
    deadline=0x0123456789abcdefULL;
    used_change=bytes;
    operations=64;
    if (writer) {
        expected[0]=rows ? VIEW_COMMIT_ROWS : VIEW_COMMIT;
        encode(expected+1,8,rows ? deadline : 0);
    }
    for (unsigned j=0;j<16;j++) expected[head+j]=version[j]=(unsigned char)(j+9);
    encode(expected+head+16,4,bytes);
    encode(expected+head+20,4,64);
    for (size_t j=4;j<bytes;j++) expected[head+20+j]=changes[j]=(unsigned char)(j*31);
    calls=written=cut=0;
    fail_at=SIZE_MAX;
    assert(send_commit(rows) && calls==1 && written==n && !memcmp(actual,expected,n));
    for (size_t i=1;i<n;i++) {
        if (bytes>60 && i>head+21 && i<n-1) continue;
        cut=i;
        calls=written=0;
        assert(send_commit(rows) && calls==3 && written==n && !memcmp(actual,expected,n));
        calls=written=0;
        fail_at=i;
        assert(!send_commit(rows) && calls==3 && written==i && !memcmp(actual,expected,i));
        fail_at=SIZE_MAX;
    }
}

int main(void) {
    link_fd=97;
    for (int writer=0;writer<=1;writer++) {
        link_fd=writer ? 96 : 97;
        writer_input=writer ? 97 : -1;
        check(writer,0,60);
        check(writer,writer,131072);
    }
    calls=0;
    used_change=3;
    assert(!send_commit(0) && !calls);
    used_change=131073;
    assert(!send_commit(0) && !calls);
    return 0;
}
