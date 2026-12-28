// Exercise the real storage word reader and writer with unaligned big-endian fields.
#include <assert.h>
#include <sys/wait.h>
#include "src/platform/common/io.c"

static void verify(U s, U at, unsigned char *bytes, U n) {
    U expected=0;
    for (U j=0;j<n;j++) {
        bytes[j]=(unsigned char)(0x80u+j*13u+at*71u);
        expected=(expected<<8)|bytes[j];
    }
    assert(bk_get(s,at,n)==expected);
}

static void encoded(U s, U at, U n, U v) {
    unsigned char *buf=ptr(s,at,n);
    U capacity=s==BATCH ? BATCH_BYTES : CAP;
    if (at) buf[-1]=0x39;
    if (at+n<capacity) buf[n]=0xb1;
    bk_set(s,at,n,v);
    assert(bk_get(s,at,n)==v);
    for (U i=0;i<n;i++) assert(buf[i]==(unsigned char)(v>>((n-1-i)*8)));
    if (at) assert(buf[-1]==0x39);
    if (at+n<capacity) assert(buf[n]==0xb1);
}

static void bad_word(U s, U at, U n, int writing, U v) {
    pid_t child=fork();
    assert(child>=0);
    if (!child) {
        if (writing) bk_set(s,at,n,v);
        else (void)bk_get(s,at,n);
        _exit(99);
    }
    int status;
    assert(waitpid(child,&status,0)==child);
    assert(WIFEXITED(status) && WEXITSTATUS(status)==2);
}

static void rejected(U s, U at, U n) {
    bad_word(s,at,n,0,0);
    bad_word(s,at,n,1,0);
}

static void check_window(void) {
    assert(sql_window(CHUNK,15)==8192);
    assert(sql_window(15,15)==15);
    assert(sql_window(8191,15)==8191);
    for (U n=4;n<=65540;n++) {
        assert(sql_window(CHUNK,n)==(n>8192 ? n : 8192));
        assert(sql_window(n,n)==n);
    }
}

static void check_sql_slot(void) {
    unsigned char buf[128]={0};
    Generation g={.bytes=buf,.length=sizeof buf};
    SqlRoot r={.token=19,.seq=9,.bytes=sizeof buf,.index=1};
    sql_latest_open();
    assert(latest);
    active=&g;
    latest->root=r;
    latest->root.seq=8;
    latest->root.bytes=group_start=64;
    atomic_store(&latest->available,8);
    assert(!sql_retained(active,&r,0));
    assert(!sql_retained(active,&r,7));
    assert(!sql_retained(generations,&r,8));
    atomic_store(&latest->available,0);
    assert(!sql_retained(active,&r,8));
    atomic_store(&latest->available,8);
    SqlRoot other=r;
    other.token++;
    assert(!sql_retained(active,&other,8));
    other=r;
    other.index=0;
    assert(!sql_retained(active,&other,8));
    other=r;
    other.record.st_ino++;
    assert(!sql_retained(active,&other,8));
    other=r;
    other.seq++;
    assert(!sql_retained(active,&other,8));
    latest->root.bytes--;
    assert(!sql_retained(active,&r,8));
    latest->root.bytes++;
    memset(buf+64,0x19,64);
    note_sql_write(64,64);
    assert(!sql_overwrites_used && sql_retained(active,&r,8)==64);
    copy_sql_arena(active,64);
    assert(!memcmp(latest->bytes,buf,sizeof buf));
    r.bytes=g.length=64;
    for (unsigned i=0;i<SQL_OVERWRITES;i++) {
        buf[2*i]=i+1;
        note_sql_write(2*i,1);
    }
    assert(sql_overwrites_used==SQL_OVERWRITES && sql_retained(active,&r,8)==64);
    copy_sql_arena(active,64);
    assert(!memcmp(latest->bytes,buf,64));
    memset(buf,0x81,64);
    for (unsigned i=0;i<64;i++) note_sql_write(i,1);
    assert(!sql_retained(active,&r,8));
    copy_sql_arena(active,0);
    assert(!memcmp(latest->bytes,buf,64));
    sql_overwrites_used=0;
    note_sql_write(12,4);
    note_sql_write(8,4);
    note_sql_write(9,10);
    assert(sql_overwrites_used==1 && sql_overwrites[0].offset==8 && sql_overwrites[0].length==11);
    note_sql_write(20,1);
    assert(sql_overwrites_used==2);
    note_sql_write(63,2);
    assert(!sql_retained(active,&r,8));
    assert(!munmap(latest,sizeof *latest));
    latest=NULL;
    active=NULL;
    group_start=sql_overwrites_used=0;
}

static int compare_sign(int x) { return (x>0)-(x<0); }

static void check_compare_pair(U l, U a, U r, U b, U n) {
    unsigned char *x=ptr(l,a,n), *y=ptr(r,b,n);
    for (U j=0;j<n;j++) x[j]=y[j]=(unsigned char)(j*37+129);
    assert(!bk_compare(l,a,r,b,n));
    assert(!bk_compare(l,a,l,a,n));
    for (U j=0;j<n;j++) {
        unsigned char old=x[j];
        x[j]=0x80;
        y[j]=0x00;
        // A later difference with the opposite ordering must not win.
        if (j+1<n) { x[j+1]=0; y[j+1]=0xff; }
        assert(compare_sign(bk_compare(l,a,r,b,n))==compare_sign(memcmp(x,y,n)));
        assert(compare_sign(bk_compare(r,b,l,a,n))==-1);
        x[j]=y[j]=old;
        if (j+1<n) x[j+1]=y[j+1]=(unsigned char)((j+1)*37+129);
    }
}

static void reject_compare(U l, U a, U r, U b, U n) {
    pid_t child=fork();
    assert(child>=0);
    if (!child) {
        (void)bk_compare(l,a,r,b,n);
        _exit(99);
    }
    int status;
    assert(waitpid(child,&status,0)==child);
    assert(WIFEXITED(status) && WEXITSTATUS(status)==2);
}

static void check_compare(void) {
    begin=17;
    end=begin+512;
    for (U n=0;n<=256;n++) {
        for (U a=0;a<8;a++) check_compare_pair(3,a,0,(3*a+1)%8,n);
        if (n) {
            check_compare_pair(3,CAP-n,0,end-begin-n,n);
            check_compare_pair(BATCH,BATCH_BYTES-n,3,CAP-n,n);
        }
    }
    // Use unequal prefixes to ensure early return cannot mask a short span.
    memset(pages[3]+CAP-16,0xff,16);
    memset(input+end-16,0x00,16);
    for (U n=8;n<=16;n+=1) {
        reject_compare(3,CAP-n+1,0,end-begin-n,n);
        reject_compare(3,CAP-n,0,end-begin-n+1,n);
    }
    reject_compare(3,UINT64_MAX,0,0,9);
    reject_compare(3,0,SLOTS,0,9);
    reject_compare(3,0,BATCH,0,UINT64_MAX);
}

int main(void) {
    check_sql_slot();
    check_window();
    check_compare();
    begin=31;
    end=127;
    bad_word(0,0,4,1,0);
    for (U n=0;n<=8;n++) {
        U mask=n==8 ? UINT64_MAX : (UINT64_C(1)<<(n*8))-1;
        if (n<8) bad_word(37,1,n,1,mask+1);
        encoded(37,CAP-n,n,mask);
        encoded(BATCH,BATCH_BYTES-n,n,mask);
        for (U at=0;at<32;at++) {
            encoded(37,at,n,mask&(at*UINT64_C(0xab09315d6279dc13)));
            encoded(BATCH,at,n,mask);
            verify(0,at,input+begin+at,n);
            verify(3,at,pages[3]+at,n);
            verify(BATCH,at,changes+at,n);
        }
        verify(0,end-begin-n,input+end-n,n);
        verify(3,CAP-n,pages[3]+CAP-n,n);
        verify(BATCH,BATCH_BYTES-n,changes+BATCH_BYTES-n,n);
    }
    memset(pages[3]+1,0xff,8);
    assert(bk_get(3,1,8)==UINT64_MAX);
    memset(pages[3]+1,0,8);
    pages[3][1]=0x80;
    assert(bk_get(3,1,8)==(UINT64_C(1)<<63));
    rejected(3,0,9);
    rejected(3,0,UINT64_MAX);
    rejected(0,end-begin-3,4);
    rejected(BATCH,BATCH_BYTES-7,8);
    rejected(3,CAP-1,2);
    rejected(SLOTS,0,1);
    rejected(3,UINT64_MAX,1);
    return 0;
}
