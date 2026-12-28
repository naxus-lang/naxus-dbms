// Exercise the server's actual COPY decoder with short reads and interrupted IO.
#include <assert.h>
#include <errno.h>
#include <unistd.h>
#include <stdlib.h>

static int fail_growth;
static void *try_growth(void *p,size_t n) {
    if (fail_growth) { ++fail_growth;return NULL; }
    return realloc(p,n);
}

static size_t chunk, calls;
static int interrupt_once, header_only;
static ssize_t limited_read(int fd,void *buf,size_t n) {
    ++calls;
    if (header_only && calls>2) _exit(12); // No body read after an invalid length.
    if (interrupt_once) {
        interrupt_once=0;
        errno=EINTR;
        return -1;
    }
    return read(fd,buf,chunk && n>chunk ? chunk : n);
}
#define realloc try_growth
#define read limited_read
#include "src/sql/session.c"
#undef read
#undef realloc

static int peer;
static void connect_engine(void) {
    int pair[2];
    assert(socketpair(AF_UNIX,SOCK_STREAM,0,pair)==0);
    link_fd=pair[0];
    peer=pair[1];
    // Preload a complete reply without a concurrent producer.
    int capacity=32768;
    assert(!setsockopt(peer,SOL_SOCKET,SO_SNDBUF,&capacity,sizeof capacity));
    assert(!setsockopt(link_fd,SOL_SOCKET,SO_RCVBUF,&capacity,sizeof capacity));
    calls=0;
}
static void disconnect_engine(void) {
    close(peer);
    close(link_fd);
    link_fd=-1;
    assert(!reap());
    assert(!range_at && !range_end);
}
static int request_range(void) {
    unsigned char k=0x20;
    return base_range(&k,1,&k,1);
}
static void stream(void) {
    unsigned char record[128], k=0x20, v[]={0,255,7};
    size_t size=tuple(record,&k,1,v,sizeof v);
    for (chunk=0;chunk<=size;++chunk) {
        connect_engine();
        for (int i=0;i<2;++i) {
            interrupt_once=1;
            assert(transfer(peer,record,size,1));
            assert(!request_range() && !interrupt_once);
            assert(base_next()==1 && base_key_size==1 && base_key[0]==k);
            assert(base_value_size==sizeof v && !memcmp(base_value,v,sizeof v));
            assert(!base_next());
        }
        disconnect_engine();
    }
    for (size_t n=0;n<size;++n) {
        connect_engine();
        assert(transfer(peer,record,n,1));
        assert(!shutdown(peer,SHUT_WR));
        int rc=request_range();
        if (n<sizeof header) assert(rc==INTERNAL);
        else {
            assert(!rc);
            if (n>=size-2) assert(base_next()==1);
            assert(base_next()==-1);
        }
        disconnect_engine();
    }
    connect_engine();
    record[0]^=1;
    assert(transfer(peer,record,size,1));
    assert(request_range()==INTERNAL);
    disconnect_engine();
}
static void wide(void) {
    static unsigned char k[256], v[65536], record[sizeof k+sizeof v+31];
    for (size_t i=0;i<sizeof v;++i) v[i]=(unsigned char)(i*73);
    size_t size=tuple(record,k,sizeof k,v,sizeof v);
    FILE *in=tmpfile();
    assert(in && fwrite(record,1,size,in)==size);
    rewind(in);
    chunk=0;
    calls=0;
    link_fd=fileno(in);
    unsigned char h[19];
    assert(range_read(h,sizeof h) && !memcmp(h,header,sizeof h));
    assert(base_next()==1 && base_key_size==sizeof k && base_value_size==sizeof v);
    assert(!memcmp(v,base_value,sizeof v) && base_next()==0);
    assert(calls==(size+sizeof range_input-1)/sizeof range_input);
    fclose(in);
    link_fd=-1;
    assert(!reap());
}
static void malformed(void) {
    unsigned char data[48], k=1, v=2;
    const size_t offsets[]={19,21,21,26,31};
    const size_t widths[]={2,4,4,4,2};
    const unsigned bad[]={3,0,257,65537,42};
    for (size_t i=0;i<sizeof bad/sizeof *bad;++i) {
        size_t size=tuple(data,&k,1,&v,1);
        encode(data+offsets[i],widths[i],bad[i]);
        connect_engine();
        assert(transfer(peer,data,size,1));
        assert(!shutdown(peer,SHUT_WR) && !request_range());
        if (offsets[i]==31) assert(base_next()==1);
        assert(base_next()==-1);
        disconnect_engine();
    }
}
static void check_many_rows(void) {
    unsigned char stream[16384], k=0x20, v=0;
    size_t n=sizeof header;
    memcpy(stream,header,n);
    for (unsigned i=0;i<1024;++i) {
        unsigned char record[48];
        v=(unsigned char)i;
        size_t size=tuple(record,&k,1,&v,1)-sizeof header-2;
        memcpy(stream+n,record+sizeof header,size);
        n+=size;
    }
    encode(stream+n,2,65535);
    n+=2;
    connect_engine();
    assert(transfer(peer,stream,n,1) && !request_range());
    for (unsigned i=0;i<1024;++i) {
        assert(base_next()==1 && base_value[0]==(unsigned char)i);
    }
    assert(!base_next() && calls<1024);
    printf("1024 rows, %zu bytes, %zu read calls\n",n,calls);
    disconnect_engine();

    // An aborted range must neither accept a second request over unread
    // bytes nor leak its buffered tail into a fresh snapshot.
    connect_engine();
    assert(transfer(peer,stream,n,1) && !request_range() && base_next()==1);
    assert(range_at<range_end && request_range()==INTERNAL);
    disconnect_engine();
    connect_engine();
    unsigned char empty[21];
    memcpy(empty,header,sizeof header);
    encode(empty+sizeof header,2,65535);
    assert(transfer(peer,empty,sizeof empty,1) && !request_range() && !base_next());
    disconnect_engine();
}
static void catalog_point(const unsigned char *k,size_t len,size_t bytes,int hit) {
    unsigned char record[sizeof range_input+1], v[sizeof range_input]={7};
    if (!hit) {
        size_t size=tuple(record,k,len,v,bytes);
        assert(transfer(peer,record,size,1));
    }
    size_t before=calls;
    assert(!base_range(k,len,k,len));
    assert(base_next()==1 && base_key_size==len && !memcmp(k,base_key,len));
    assert(base_value_size==bytes && !memcmp(v,base_value,bytes));
    assert(!base_next() && ((before==calls)==hit));
}

static void catalog_lengths(void) {
    unsigned char k[]={0x11,0x61},v[]={4,5,6};
    size_t n=tuple(range_input,k,sizeof k,v,sizeof v)-2;
    range_received=0;
    range_at=sizeof header;
    for (size_t end=range_at;end<n;++end) {
        range_end=end;
        assert(!buffered_pair() && range_at==sizeof header);
    }
    range_end=n;
    unsigned char *p=range_input+range_at;
    const uint32_t invalid[]={0,257,UINT32_MAX};
    for (size_t i=0;i<sizeof invalid/sizeof *invalid;++i) {
        encode(p+2,4,invalid[i]);
        assert(!buffered_pair() && range_at==sizeof header);
    }
    encode(p+2,4,sizeof k);
    encode(p+8,4,UINT32_MAX);
    assert(!buffered_pair() && range_at==sizeof header);
    encode(p+8,4,sizeof v);
    assert(buffered_pair() && range_at==n);
    assert(base_key_size==sizeof k && !memcmp(base_key,k,sizeof k));
    assert(base_value_size==sizeof v && !memcmp(base_value,v,sizeof v));
    range_at=range_end=0;
}

static void catalog_stream(void) {
    unsigned char name[]={0x11,'a'}, b[]={0x11,'b'}, row[]={0x20,1}, index[]={0x30,1};
    unsigned char lo=0x13, hi=0x15;
    assert(catalog_range(&lo,1,&hi,1) && !catalog_range(&lo,1,&lo,1));
    assert(!catalog_range(name,2,b,2));
    connect_engine();
    chunk=1;
    has_snapshot=reusable_view=1;
    catalog_point(name,2,5,0);
    catalog_point(b,2,7,0);
    catalog_point(name,2,5,1);
    catalog_point(b,2,7,1);
    assert(catalog_replies.count==2);
    for (int i=0;i<2;++i) {
        catalog_point(row,2,9,0);
        catalog_point(index,2,11,0);
    }
    assert(catalog_replies.count==2);
    for (int i=2;i<=CATALOG_REPLIES;++i) {
        unsigned char k[]={0x11,(unsigned char)('a'+i)};
        catalog_point(k,2,5,0);
        catalog_point(k,2,5,i<CATALOG_REPLIES);
    }
    assert(catalog_replies.count==CATALOG_REPLIES);
    disconnect_engine();
    assert(!catalog_replies.count && !catalog_replies.used && !catalog_replies.building);

    connect_engine();
    reusable_view=1;
    chunk=513;
    size_t limit=sizeof range_input-31-sizeof name;
    catalog_point(name,2,limit+1,0);
    assert(!catalog_replies.count);
    catalog_point(name,2,limit,0);
    catalog_point(name,2,limit,1);
    catalog_point(b,2,2,0);
    assert(catalog_replies.count==1 && catalog_replies.used==sizeof range_input);
    disconnect_engine();

    // A valid prefix without the terminal marker cannot be replayed.
    connect_engine();
    reusable_view=1;
    unsigned char record[64];
    size_t size=tuple(record,name,2,b,2);
    assert(transfer(peer,record,size-2,1) && !shutdown(peer,SHUT_WR));
    assert(!base_range(name,2,name,2) && base_next()==1 && base_next()==-1);
    assert(!catalog_replies.count && !catalog_replies.used);
    disconnect_engine();
    connect_engine();
    catalog_point(name,2,2,0);
    assert(!catalog_replies.count);
    disconnect_engine();
}

static void provisional(int writing) {
    connect_engine();
    writer_view=writing;
    reusable_view=!writing;
    protocol=5;
    role=2;
    statement=writing ? UPDATE_K : SELECT_K;
    tx=IDLE;
    has_snapshot=0;
    base_seq=6;
    encode(version+8,8,7);
    view_state=VIEW_PENDING;
}

static void combined(int writing) {
    unsigned char record[48], frame[38], k=0x20, v=7;
    size_t size=tuple(record,&k,1,&v,1);
    chunk=1;
    provisional(writing);
    for (int i=0;i<2;++i) {
        assert(transfer(peer,record,size,1) && !request_range());
        assert(transfer(peer,frame,sizeof frame,0));
        assert(frame[0]==(i ? 4 : (writing ? VIEW_EDIT_RANGE : VIEW_RANGE)) && number(frame+1,4)==size);
        if (writing) assert(base_seq==7);
        assert(frame[25+5]==k && frame[30+5]==k);
        assert(has_snapshot && base_next()==1 && base_value[0]==v && !base_next());
        assert(sql_confirm_view()==1);
    }
    disconnect_engine();
    has_snapshot=0;
    for (size_t n=0;n<sizeof header;++n) {
        provisional(writing);
        assert(transfer(peer,record,n,1) && !shutdown(peer,SHUT_WR));
        assert(request_range()==INTERNAL && sql_confirm_view()==INTERNAL && !has_snapshot);
        disconnect_engine();
    }
    for (int range=0;range<=1;++range) {
        for (int tail=0;tail<=1;++tail) {
            unsigned char stale[]={VIEW_STALE,0};
            provisional(writing);
            assert(transfer(peer,stale,1+tail,1) && !shutdown(peer,SHUT_WR));
            if (range) assert(request_range()==INTERNAL);
            assert(sql_confirm_view()==(tail ? INTERNAL : 0) && !has_snapshot);
            assert(transfer(peer,frame,range ? sizeof frame : 1,0));
            assert(frame[0]==(writing ? (range ? VIEW_EDIT_RANGE : VIEW_EDIT) :
                                     (range ? VIEW_RANGE : VIEW_RESUME)));
            assert(base_seq==6);
            assert(recv(peer,frame,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
            disconnect_engine();
        }
    }
    chunk=0;
}

static void point_view(void) {
    connect_engine();
    protocol=5;
    statement=SELECT_K;
    tx=IDLE;
    has_snapshot=0;
    reusable_view=1;
    view_state=VIEW_PENDING;
}

static void point_end(void) {
    unsigned char k[9], v=7, reply[80], request_frame[54], extra;
    row_key(k,9);
    for (int present=0;present<2;++present) {
        size_t n=tuple(reply,k,9,&v,1);
        if (!present) {
            n=sizeof header+2;
            encode(reply+sizeof header,2,65535);
        }
        for (int kind=0;kind<4;++kind) {
            point_view();
            reply[n]=kind==2 ? VIEW_STALE : VIEW_PARK;
            reply[n+1]=0;
            chunk=kind==3 ? 0 : 1;
            assert(transfer(peer,reply,n+(kind==1 ? 0 : kind==3 ? 2 : 1),1));
            assert(!shutdown(peer,SHUT_WR));
            assert(!sql_last_point(9) && has_snapshot && expect_park);
            assert(transfer(peer,request_frame,sizeof request_frame,0));
            assert(request_frame[0]==VIEW_LAST_POINT && number(request_frame+1,4)==49);
            if (present) assert(base_next()==1 && !parked_view && base_value[0]==v);
            if (!kind) {
                assert(!base_next() && parked_view && !expect_park);
                assert(sql_confirm_view()==1 && !finish_view(0));
                assert(request_range()==INTERNAL);
            } else {
                assert(base_next()==-1 && !parked_view && expect_park);
            }
            assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
            disconnect_engine();
            assert(!expect_park);
        }
    }
    point_view();
    assert(!sql_last_point(SQL_NULL) && !expect_park && view_state==VIEW_PENDING);
    assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
    disconnect_engine();
    point_view();
    reply[0]=VIEW_STALE;
    assert(transfer(peer,reply,1,1) && !shutdown(peer,SHUT_WR));
    assert(sql_last_point(9)==INTERNAL && !has_snapshot && sql_confirm_view()==0);
    disconnect_engine();
    chunk=0;
}

static void index_values(void) {
    unsigned char record[64], k[9], v[]={1,1,0,0,0,0,7};
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    row_key(k,9);
    size_t size=tuple(record,k,9,v,sizeof v);
    connect_engine();
    Object index={.col=2,.idx=3};
    objects=&index;
    const int kinds[]={SELECT_K,DELETE_K,UPDATE_K};
    for (size_t i=0;i<sizeof kinds/sizeof *kinds;++i) {
        statement=kinds[i];
        previous[1].biased=99;
        previous[2].biased=123;
        assert(transfer(peer,record,size,1) && !sql_range(9,9));
        assert(sql_row()==1 && fields[1].biased==7 && !sql_row());
        assert(previous[1].biased==(statement==UPDATE_K ? 7 : 99));
        assert(previous[2].biased==123);
        if (statement==SELECT_K) continue;
        added=removed=0;
        if (statement==UPDATE_K) sql_assign(1,8,0);
        assert(!sql_delta(0,statement==UPDATE_K ? 7 : 8));
        assert(removed==1 && number(removals[0].b+6,4)==7);
        assert(added==(statement==UPDATE_K));
        if (added) assert(number(additions[0].b+6,4)==8);
    }
    objects=NULL;
    added=removed=0;
    disconnect_engine();
}

static void buffered_header(void) {
    const unsigned char *k,*v;
    size_t n;
    pending=-1;
    cursor=stop=0;
    for (size_t offset=0;offset<8;++offset) {
        unsigned char *p=range_input+offset;
        memset(p,0,19);
        encode(p,2,2);
        encode(p+2,4,9);
        p[6]=0xff-offset;
        p[7]=offset+17;
        range_at=offset;
        range_end=offset+18;
        assert(!buffered_row(&k,&v,&n) && range_at==offset);
        ++range_end;
        for (unsigned i=0;i<48;++i) {
            p[i/8]^=1u<<(i%8);
            assert(!buffered_row(&k,&v,&n) && range_at==offset);
            p[i/8]^=1u<<(i%8);
        }
        assert(buffered_row(&k,&v,&n) && range_at==range_end);
        assert(k==p+6 && v==p+19 && n==0);
    }
    range_at=range_end=0;
}

static void buffered_update(void) {
    unsigned char rec[64],k[9],v[]={1,1,0,0,0,0,7};
    protocol=5;
    statement=UPDATE_K;
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    row_key(k,9);
    size_t n=tuple(rec,k,9,v,sizeof v);
    v[6]=8;
    for (int edit=0;edit<4;++edit) {
        clear_changes();
        row_key(k,edit==1 ? 8 : 9);
        if (edit) assert(!record(edit==3 ? 8 : 7,k,9,v,edit==3 ? 0 : sizeof v) && !sql_seal());
        for (chunk=0;chunk<=n;++chunk) {
            connect_engine();
            tx=ACTIVE;
            writer_view=1;
            assert(transfer(peer,rec,n,1) && !sql_range(9,9));
            key[0]=base_key[0]=0xff;
            if (edit==3) assert(!sql_row());
            else {
                assert(sql_row()==1 && sql_read(0)==9 && sql_read(1)==(edit==2 ? 8 : 7));
                assert(previous[1].biased==fields[1].biased);
                if (!chunk && edit<2) assert(key[0]==0xff && base_key[0]==0xff);
                assert(!sql_row());
            }
            writer_view=0;
            tx=IDLE;
            disconnect_engine();
        }
    }
    chunk=0;
    clear_changes();
}
static void buffered_select(void) {
    unsigned char rec[64], stream[128], k[9], v[]={1,1,0,0,0,0,7};
    clear_changes();
    protocol=5;
    statement=SELECT_K;
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    row_key(k,9);
    size_t first=tuple(stream,k,9,v,sizeof v)-2;
    row_key(k,11);
    v[6]=8;
    size_t second=tuple(rec,k,9,v,sizeof v)-sizeof header;
    memcpy(stream+first,rec+sizeof header,second);
    for (chunk=0;chunk<=first+second;++chunk) {
        connect_engine();
        assert(transfer(peer,stream,first+second,1) && !sql_range(9,11));
        key[0]=base_key[0]=value[0]=base_value[0]=0xff;
        assert(sql_row()==1 && sql_read(0)==9 && sql_read(1)==7);
        assert(sql_row()==1 && sql_read(0)==11 && sql_read(1)==8);
        if (!chunk) {
            assert(calls==1 && key[0]==0xff && base_key[0]==0xff);
            assert(value[0]==0xff && base_value[0]==0xff);
        }
        assert(!sql_row());
        disconnect_engine();
    }
    // A private key preceding the last two base rows leaves a pending
    // base row. It must be returned before another buffered tuple.
    chunk=0;
    row_key(k,8);
    assert(!record(6,k,9,v,sizeof v) && !sql_seal());
    connect_engine();
    assert(transfer(peer,stream,first+second,1) && !sql_range(8,11));
    assert(sql_row()==1 && sql_read(0)==8 && pending==1 && cursor==stop);
    assert(sql_row()==1 && sql_read(0)==9 && sql_read(1)==7);
    assert(sql_row()==1 && sql_read(0)==11 && !sql_row());
    disconnect_engine();
    clear_changes();
    // Both paths must reject out-of-range keys and malformed layouts.
    for (int split=0;split<=1;++split) {
        chunk=split;
        for (int bad=0;bad<3;++bad) {
            connect_engine();
            row_key(k,bad==0 ? 8 : bad==1 ? 12 : 9);
            v[0]=bad==2 ? 2 : 1;
            size_t n=tuple(rec,k,9,v,sizeof v);
            assert(transfer(peer,rec,n,1) && !sql_range(9,11));
            assert(sql_row()==INTERNAL);
            disconnect_engine();
        }
    }
    chunk=0;
}

static void failed_batch(void) {
    int client[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,client));
    channel=client[0];
    for (int delta=-1;delta<=1;++delta) {
        connect_engine();
        reusable_view=1;
        assert(sql_view_buffer()==sizeof range_input);
        // Simulate an error immediately before, at or after the batch end.
        // EOF before the remaining bytes must not be treated as success.
        range_received=VIEW_BATCH_BYTES+delta;
        assert(!shutdown(peer,SHUT_WR));
        assert(check_failed_range()==(delta==0 ? 0 : INTERNAL));
        assert(calls==(delta==0 ? 0u : 1u));
        disconnect_engine();
        assert(!range_received && !sql_view_buffer());
    }
    connect_engine();
    reusable_view=1;
    // At a split field, stop exactly on the byte boundary. Never wait for
    // the next byte or consume it when it is already available.
    for (size_t n=1;n<=2;++n) {
        unsigned char h[2]={0,2},extra;
        range_received=VIEW_BATCH_BYTES-1;
        assert(transfer(peer,h,n,1) && !shutdown(peer,SHUT_WR));
        assert(!check_failed_range() && calls==1);
        assert(range_received==VIEW_BATCH_BYTES);
        if (n==2) assert(read(link_fd,&extra,1)==1 && extra==2);
        disconnect_engine();
        connect_engine();
        reusable_view=1;
    }
    // Framing errors entirely inside the boundary must still win.
    unsigned char bad[2]={0,3};
    range_received=VIEW_BATCH_BYTES-2;
    assert(transfer(peer,bad,2,1));
    assert(check_failed_range()==INTERNAL && calls==1);
    disconnect_engine();
    connect_engine();
    reusable_view=1;
    range_received=19;
    query_deadline=(QueryDeadline){.ms=1};
    assert(check_failed_range()==TX_TIMEOUT && !calls);
    // A still-open reader that sends no further bytes must time out.
    query_deadline=(QueryDeadline){.ms=now_ms()+15};
    assert(check_failed_range()==TX_TIMEOUT && !calls);
    query_deadline=(QueryDeadline){0};
    close(client[1]);
    assert(check_failed_range()==CANCELLED && !calls);
    disconnect_engine();
    close(channel);
    channel=-1;
}

// One request, 16 rows, a COPY trailer and exactly one release marker.
static void range_end_request(void) {
    unsigned char frame[54], k[9], hi[9], expected[49], extra;
    row_key(k,9);
    row_key(hi,24);
    assert(tuple(expected,k,9,hi,9)==sizeof expected);
    assert(transfer(peer,frame,sizeof frame,0));
    assert(frame[0]==VIEW_LAST_RANGE && number(frame+1,4)==sizeof expected);
    assert(!memcmp(frame+5,expected,sizeof expected));
    assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
}

static void range_release(void) {
    unsigned char stream[512], rec[64], k[9], v[]={1,1,0,0,0,0,0};
    unsigned char tail[]={255,255,VIEW_PARK,VIEW_PARK};
    clear_changes();
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    memcpy(stream,header,sizeof header);
    size_t n=sizeof header;
    for (unsigned i=0;i<16;++i) {
        row_key(k,9+i);
        v[6]=(unsigned char)(42+i);
        size_t bytes=tuple(rec,k,9,v,sizeof v)-sizeof header-2;
        memcpy(stream+n,rec+sizeof header,bytes);
        n+=bytes;
    }
    memcpy(stream+n,tail,sizeof tail);
    n+=3;
    for (chunk=0;chunk<=n;++chunk) {
        point_view();
        interrupt_once=1;
        assert(transfer(peer,stream,n,1) && !sql_last_range(9,24));
        assert(has_snapshot && expect_park && !interrupt_once);
        for (unsigned i=0;i<16;++i) {
            assert(sql_row()==1 && sql_read(0)==9+i && sql_read(1)==42+i);
            assert(!parked_view && expect_park);
        }
        assert(!sql_row() && parked_view && !expect_park && !range_received);
        assert(sql_confirm_view()==1 && !finish_view(0));
        range_end_request();
        assert(request_range()==INTERNAL);
        disconnect_engine();
    }
    chunk=1;
    point_view();
    assert(transfer(peer,stream,sizeof header,1) && transfer(peer,tail,3,1));
    assert(!sql_last_range(9,24) && !sql_row() && parked_view && !expect_park);
    assert(!finish_view(0));
    range_end_request();
    disconnect_engine();

    // EOF at every byte, including just after the trailer, is not a stale view.
    chunk=0;
    for (size_t cut=0;cut<n;++cut) {
        point_view();
        assert(transfer(peer,stream,cut,1) && !shutdown(peer,SHUT_WR));
        if (cut<sizeof header) {
            assert(sql_last_range(9,24)==INTERNAL && !has_snapshot);
            assert(sql_confirm_view()==INTERNAL);
        } else {
            assert(!sql_last_range(9,24) && has_snapshot);
            uint64_t status;
            do status=sql_row(); while (status==1);
            assert(status==INTERNAL && sql_confirm_view()==1);
        }
        assert(!parked_view);
        range_end_request();
        disconnect_engine();
        assert(!expect_park && !range_received);
    }
    for (int extra=0;extra<=1;++extra) {
        point_view();
        stream[n-1]=extra ? VIEW_PARK : VIEW_STALE;
        assert(transfer(peer,stream,n+extra,1) && !shutdown(peer,SHUT_WR));
        assert(!sql_last_range(9,24));
        for (int i=0;i<16;++i) assert(sql_row()==1);
        assert(sql_row()==INTERNAL && !parked_view && sql_confirm_view()==1);
        range_end_request();
        disconnect_engine();
    }

    // A stale refusal before the first header allows rebinding only at EOF.
    for (int extra=0;extra<=1;++extra) {
        unsigned char refusal[]={VIEW_STALE,VIEW_PARK};
        point_view();
        chunk=1;
        assert(transfer(peer,refusal,1+extra,1) && !shutdown(peer,SHUT_WR));
        assert(sql_last_range(9,24)==INTERNAL && !has_snapshot);
        assert(sql_confirm_view()==(extra ? INTERNAL : 0));
        range_end_request();
        disconnect_engine();
    }

    // A second marker arriving after a completed response must not authorize
    // another range. Simulate the next statement with the same parked reader.
    point_view();
    assert(transfer(peer,stream,n,1) && !sql_last_range(9,24));
    for (int i=0;i<16;++i) assert(sql_row()==1);
    assert(!sql_row() && !finish_view(0));
    range_end_request();
    has_snapshot=parked_view=0;
    view_state=VIEW_PENDING;
    assert(transfer(peer,stream+n,1,1) && transfer(peer,stream,n,1));
    assert(sql_last_range(9,24)==INTERNAL && sql_confirm_view()==INTERNAL);
    assert(!has_snapshot && !parked_view);
    disconnect_engine();

    // An expression error leaves unread rows. Check that batch only, with
    // EOF or an incorrect release taking priority over the expression error.
    int client[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,client));
    channel=client[0];
    for (int kind=0;kind<4;++kind) {
        point_view();
        chunk=kind==3 ? 0 : 1;
        stream[n-1]=kind==2 ? VIEW_STALE : VIEW_PARK;
        assert(transfer(peer,stream,n-(kind==1)+(kind==3),1) && !shutdown(peer,SHUT_WR));
        assert(!sql_last_range(9,24) && sql_row()==1);
        assert(check_failed_range()==(kind ? INTERNAL : 0));
        assert(parked_view==!kind && !failed_limit);
        range_end_request();
        disconnect_engine();
    }
    // A marker just beyond the one-MiB validation boundary must stay unread.
    chunk=0;
    point_view();
    assert(transfer(peer,stream,sizeof header,1) && !sql_last_range(9,24));
    range_received=VIEW_BATCH_BYTES-2;
    assert(transfer(peer,tail,3,1));
    assert(!check_failed_range() && range_received==VIEW_BATCH_BYTES);
    unsigned char event;
    assert(expect_park && !parked_view && read(link_fd,&event,1)==1 && event==VIEW_PARK);
    range_end_request();
    disconnect_engine();
    close(client[0]);
    close(client[1]);
    channel=-1;
}

// The index scan has already confirmed the snapshot. Only an equal-key
// lookup on the final primary key can release it without another request.
static void index_frame(unsigned char op, const unsigned char *lo,
                        const unsigned char *hi, size_t width) {
    unsigned char frame[64], expected[59], extra;
    size_t n=tuple(expected,lo,width,hi,width);
    assert(transfer(peer,frame,n+5,0));
    assert(frame[0]==op && number(frame+1,4)==n && !memcmp(frame+5,expected,n));
    assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
}

static void join_release(void) {
    unsigned char k[9], v=7, reply[80], outer[PRIMARY_FRAME];
    clear_changes();
    table_id=1;
    row_key(k,9);
    size_t bytes=tuple(outer+5,k,9,k,9);
    encode(outer+1,4,bytes);
    outer[0]=VIEW_RANGE;
    assert(outer_point(outer,sizeof outer));
    assert(!outer_point(outer,sizeof outer-1));
    for (unsigned i=LOW_DIGITS-5;i<LOW_DIGITS+4;++i) {
        outer[i]^=1;
        assert(!outer_point(outer,sizeof outer));
        outer[i]^=1;
    }
    outer[LOW_DIGITS-5]=outer[HIGH_DIGITS-5]=0x10;
    assert(!outer_point(outer,sizeof outer));
    outer[LOW_DIGITS-5]=outer[HIGH_DIGITS-5]=0x20;
    int access=role;
    for (int present=0;present<2;++present) {
        size_t n=tuple(reply,k,9,&v,1);
        if (!present) {
            n=sizeof header+2;
            encode(reply+sizeof header,2,65535);
        }
        for (int kind=0;kind<4;++kind) {
            point_view();
            view_state=VIEW_DIRECT;
            has_snapshot=1;
            role=ahead.access=1;
            ahead.phase=RANGE_PROPOSED;
            ahead.worker=engine;
            ahead.token=db_token;
            ahead.seq=base_seq;
            ahead.length=sizeof outer;
            memcpy(ahead.frame,outer,sizeof outer);
            reply[n]=kind==2 ? VIEW_STALE : VIEW_PARK;
            reply[n+1]=0;
            chunk=kind==3 ? 0 : 1;
            assert(transfer(peer,reply,n+(kind==1 ? 0 : kind==3 ? 2 : 1),1));
            assert(!shutdown(peer,SHUT_WR));
            assert(!sql_last_point(9) && expect_park==VIEW_LAST_POINT);
            index_frame(VIEW_LAST_POINT,k,k,9);
            if (present) assert(base_next()==1 && !parked_view && base_value[0]==v);
            if (!kind) assert(!base_next() && parked_view && !expect_park && !finish_view(0));
            else assert(base_next()==-1 && !parked_view && expect_park && has_snapshot);
            disconnect_engine();
        }
    }
    role=access;
    chunk=0;
}

// Both COPY responses and the final marker may share a read. A failed
// or incomplete second response never permits an independent lookup.
static void join_chain(void) {
    unsigned char k[9],right[9],v[]={1,1,0,0,0,0,7}, reply[120],extra,frame[CHAIN_FRAME];
    clear_changes();
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2,.flags=1};
    layout=table_id=1;
    primary=0;
    row_key(k,9);
    row_key(right,7);
    size_t first=tuple(reply,k,9,v,sizeof v);
    size_t all=first+tuple(reply+first,right,9,v,sizeof v);
    reply[all++]=VIEW_PARK;
    int access=role;
    for (size_t n=0;n<=all+1;++n) {
        point_view();
        chunk=n%3;
        role=1;
        follow=FOLLOW_OUTER;
        memcpy(follow_key,right,5);
        slice_width=19+sizeof v;
        slice_offset=22;
        assert(transfer(peer,reply,n>all ? all : n,1) && !shutdown(peer,SHUT_WR));
        int code=(int)sql_range(9,9);
        assert(transfer(peer,frame,sizeof frame,0));
        assert(frame[0]==VIEW_CHAIN && outer_point(frame,sizeof frame));
        assert(!memcmp(frame+PRIMARY_FRAME,right,5) && number(frame+PRIMARY_FRAME+5,2)==26);
        assert(number(frame+PRIMARY_FRAME+7,2)==22);
        ahead.phase=RANGE_PROPOSED;
        ahead.worker=engine;
        ahead.access=role;
        ahead.token=db_token;
        ahead.seq=base_seq;
        ahead.length=sizeof frame;
        memcpy(ahead.frame,frame,sizeof frame);
        if (!code && sql_row()==1 && !sql_row()) {
            assert(follow==FOLLOW_INNER && !memcmp(follow_key,right,9));
            code=(int)sql_last_point(n==all+1 ? 8 : 7);
            if (n==all+1) assert(code==INTERNAL);
            if (!code && sql_row()==1 && !sql_row()) {
                assert(n==all && parked_view && !expect_park && !finish_view(0));
            } else assert(!parked_view && n!=all);
        } else assert(n<first && !parked_view);
        assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
        disconnect_engine();
    }
    // Simulate an ON error after reading the inner row but before the
    // next sql_row(). The outer read may have covered the whole reply.
    int client[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,client));
    channel=client[0];
    for (int i=1;i<=5;++i) {
        int kind=i%5;
        point_view();
        chunk=0;
        has_snapshot=1;
        view_state=VIEW_DIRECT;
        follow=FOLLOW_INNER;
        memcpy(follow_key,right,9);
        expect_park=VIEW_LAST_POINT;
        ahead.phase=RANGE_PROPOSED;
        ahead.length=CHAIN_FRAME;
        ahead.frame[0]=VIEW_CHAIN;
        reply[all-1]=kind==2 ? VIEW_STALE : VIEW_PARK;
        reply[all]=0;
        size_t bytes=all-(kind==1 ? 1 : kind==4 ? 3 : 0)+(kind==3);
        memcpy(range_input,reply,bytes);
        range_at=first;
        range_end=bytes;
        assert(!shutdown(peer,SHUT_WR));
        assert(!sql_range(7,7) && sql_row()==1 && !parked_view);
        assert(check_failed_range()==(kind ? INTERNAL : 0));
        assert(parked_view==!kind);
        assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
        disconnect_engine();
    }
    close(client[0]); close(client[1]); channel=-1;
    role=access;
}

static void index_direct(void) {
    point_view();
    view_state=VIEW_DIRECT;
    has_snapshot=1;
    expect_park=VIEW_LAST_INDEX_ROW;
}

static void index_release(void) {
    unsigned char k[9], v[]={1,1,0,0,0,0,7}, reply[64], extra;
    clear_changes();
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    row_key(k,9);
    size_t n=tuple(reply,k,sizeof k,v,sizeof v);
    reply[n]=reply[n+1]=VIEW_PARK;
    for (chunk=0;chunk<=n+1;++chunk) {
        index_direct();
        interrupt_once=1;
        assert(transfer(peer,reply,n+1,1) && !shutdown(peer,SHUT_WR));
        assert(!sql_range(9,9) && !interrupt_once);
        assert(sql_row()==1 && sql_read(0)==9 && sql_read(1)==7);
        assert(!parked_view && expect_park==VIEW_LAST_INDEX_ROW);
        assert(!sql_row() && parked_view && !expect_park && !range_received);
        assert(sql_confirm_view()==1 && !finish_view(0));
        assert(sql_range(9,9)==INTERNAL);
        index_frame(VIEW_LAST_INDEX_ROW,k,k,sizeof k);
        disconnect_engine();
    }

    // Truncate at every byte, then replace the marker or append a second
    // one. Neither a partial reply nor STALE can reopen a confirmed view.
    chunk=0;
    for (size_t cut=0;cut<=n+2;++cut) {
        index_direct();
        reply[n]=cut==n+1 ? VIEW_STALE : VIEW_PARK;
        assert(transfer(peer,reply,cut,1) && !shutdown(peer,SHUT_WR));
        uint64_t status=sql_range(9,9);
        if (cut>=sizeof header) {
            assert(!status);
            status=sql_row();
            if (status==1) status=sql_row();
        }
        assert(status==INTERNAL && !parked_view && sql_confirm_view()!=0);
        index_frame(VIEW_LAST_INDEX_ROW,k,k,sizeof k);
        disconnect_engine();
        assert(!expect_park && !range_received);
    }
    index_direct();
    unsigned char stale=VIEW_STALE;
    assert(transfer(peer,&stale,1,1) && !shutdown(peer,SHUT_WR));
    assert(sql_range(9,9)==INTERNAL && !parked_view && sql_confirm_view()!=0);
    index_frame(VIEW_LAST_INDEX_ROW,k,k,sizeof k);
    disconnect_engine();

    // Invalid shapes and an unconfirmed view must fail before any IPC.
    for (int bad=0;bad<8;++bad) {
        index_direct();
        unsigned char lo[9], hi[9];
        row_key(lo,9);
        row_key(hi,9);
        if (bad==0) row_key(hi,10);
        if (bad==1) row_key(hi,8);
        if (bad==2) hi[4]^=1;
        if (bad==3) lo[0]=hi[0]=0x30;
        if (bad==6) has_snapshot=0;
        if (bad==7) view_state=VIEW_PENDING;
        assert(!shutdown(peer,SHUT_WR));
        assert(base_range(lo,bad==4 ? 8 : 9,hi,bad==5 ? 8 : 9)==INTERNAL);
        assert(!parked_view && recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
        disconnect_engine();
    }
}

// Drive the producer of the final-row flag too. Zero matches still need a
// separate park, and generic seeks may be followed by another scan.
static void index_seek_release(void) {
    clear_changes();
    field_count=2;
    fields[0]=(Field){.id=1,.flags=2};
    fields[1]=(Field){.id=2};
    primary=0;
    layout=table_id=1;
    int client[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,client));
    channel=client[0];
    Object index={.kind=SECONDARY,.id=3,.owner=1,.col=2,.idx=3};
    objects=&index;
    object_count=1;
    IndexKey lo=entry(3,(Field){.biased=7},0), hi=entry(3,(Field){.biased=7},UINT32_MAX);
    unsigned char records[96], rec[64], k[9], v[]={1,1,0,0,0,0,7};
    for (int final=0;final<=1;++final) {
        for (unsigned count=0;count<=2;++count) {
            point_view();
            chunk=count==2 ? 1 : 0;
            size_t n=sizeof header;
            memcpy(records,header,n);
            for (unsigned i=0;i<count;++i) {
                IndexKey item_key=entry(3,(Field){.biased=7},9+i*2);
                size_t len=tuple(rec,item_key.b,14,v,0)-sizeof header-2;
                memcpy(records+n,rec+sizeof header,len);
                n+=len;
            }
            encode(records+n,2,65535);
            assert(transfer(peer,records,n+2,1));
            assert(!(final ? sql_last_index_seek(0,7) : sql_index_seek(0,7)));
            assert(has_snapshot && view_state==VIEW_DIRECT && !parked_view && !expect_park);
            index_frame(VIEW_RANGE,lo.b,hi.b,14);
            for (unsigned i=0;i<count;++i) {
                int last=final && i+1==count;
                row_key(k,9+i*2);
                size_t len=tuple(rec,k,sizeof k,v,sizeof v);
                if (last) rec[len++]=VIEW_PARK;
                assert(transfer(peer,rec,len,1));
                assert(sql_index_row()==1 && sql_read(0)==9+i*2 && sql_read(1)==7);
                assert(parked_view==last && !expect_park);
                index_frame(last ? VIEW_LAST_INDEX_ROW : 4,k,k,sizeof k);
            }
            assert(!sql_index_row());
            unsigned char event=VIEW_PARK;
            if (!final || !count) assert(transfer(peer,&event,1,1));
            assert(!finish_view(0) && parked_view);
            if (!final || !count) {
                assert(transfer(peer,&event,1,0) && event==VIEW_PARK);
            }
            assert(recv(peer,&event,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
            disconnect_engine();
        }
    }
    free(pks);
    pks=NULL;
    pk_count=pk_at=pk_cap=0;
    fail_growth=1;
    // A single index match and the primary response can share one
    // read. Every truncation is final and must not emit a second query.
    IndexKey one=entry(3,(Field){.biased=7},9);
    size_t prefix=tuple(records,one.b,14,v,0);
    row_key(k,9);
    size_t both=prefix+tuple(records+prefix,k,9,v,sizeof v);
    records[both++]=VIEW_PARK;
    range_lo_at=range_hi_at=1;
    for (int split=0;split<2;++split) {
        for (size_t cut=0;cut<=both;++cut) {
            point_view();
            chunk=split;
            if (cut) assert(transfer(peer,records,cut,1));
            assert(!shutdown(peer,SHUT_WR));
            int status=sql_last_index_seek(0,7);
            if (cut<prefix) assert(status==INTERNAL);
            else {
                assert(!status && follow==FOLLOW_ROW && !parked_view);
                if (cut==both) {
                    assert(sql_index_row()==1 && sql_read(0)==9 && !sql_index_row());
                    assert(parked_view && !finish_view(0));
                } else assert(sql_index_row()==INTERNAL && !parked_view);
            }
            unsigned char frame[INDEX_FRAME],extra;
            assert(transfer(peer,frame,sizeof frame,0) && index_equality(frame,sizeof frame));
            assert(number(frame+1,4)==VIEW_FOLLOW_BYTES &&
                   !memcmp(frame+5+VIEW_INTERVAL,k,VIEW_PREFIX));
            assert(recv(peer,&extra,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
            disconnect_engine();
            assert(follow==FOLLOW_NONE);
        }
    }
    for (int bad=0;bad<4;++bad) {
        point_view();
        chunk=0;
        unsigned char corrupt[128];
        memcpy(corrupt,records,both);
        if (!bad) corrupt[prefix+25+8]^=1;
        if (bad==1) corrupt[both-1]=VIEW_STALE;
        if (bad==2) corrupt[prefix]=VIEW_STALE;
        if (bad==3) corrupt[both]=0;
        assert(transfer(peer,corrupt,both+(bad==3),1) && !shutdown(peer,SHUT_WR));
        assert(!sql_last_index_seek(0,7));
        assert(sql_index_row()==INTERNAL && !parked_view && view_state!=VIEW_REJECTED);
        disconnect_engine();
    }
    assert(!pks && fail_growth==1);
    // A second hit needs the ordinary PK list. Coalescing or splitting
    // the index reply must not turn its allocation failure into INTERNAL.
    for (int split=0;split<2;++split) {
        point_view();
        chunk=split;
        unsigned char body[80];
        IndexKey second=entry(3,(Field){.biased=7},10);
        size_t n=tuple(body,second.b,14,v,0);
        memcpy(records+prefix-2,body+sizeof header,n-sizeof header);
        n=prefix-2+n-sizeof header;
        assert(transfer(peer,records,n,1) && !shutdown(peer,SHUT_WR));
        fail_growth=1;
        assert(sql_last_index_seek(0,7)==LIMIT && fail_growth==2 && !pks);
        assert(!check_failed_range() && !parked_view && follow==FOLLOW_NONE);
        disconnect_engine();
    }
    fail_growth=0;
    range_lo_at=range_hi_at=0;
    free(pks);
    pks=NULL;
    pk_count=pk_at=pk_cap=0;
    objects=NULL;
    object_count=used_index=0;
    close(client[0]);
    close(client[1]);
    channel=-1;
    chunk=0;
}

// Test the parked reader's stdin, not the session's reply decoder.
static void resume_input(const unsigned char *data,size_t n) {
    int fds[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,fds));
    assert(write(fds[1],data,n)==(ssize_t)n);
    close(fds[1]);
    assert(dup2(fds[0],STDIN_FILENO)==STDIN_FILENO);
    if (fds[0]!=STDIN_FILENO) close(fds[0]);
    calls=0;
    interrupt_once=1;
}

static void resume_reject(const unsigned char *data,size_t n) {
    pid_t child=fork();
    assert(child>=0);
    if (!child) {
        unsigned char request[VIEW_REQUEST];
        size_t body=0;
        resume_input(data,n);
        chunk=0;
        read_resume(request,&body);
        _exit(1);
    }
    int status;
    assert(waitpid(child,&status,0)==child);
    assert(WIFEXITED(status) && WEXITSTATUS(status)==7);
}

static void resume_tests(void) {
    int saved=dup(STDIN_FILENO);
    assert(saved>=0 || errno==EBADF);
    assert(VIEW_REQUEST==548);
    unsigned char frame[VIEW_REQUEST+1]={0}, request[VIEW_REQUEST+1], k[256];
    for (size_t i=0;i<sizeof k;++i) k[i]=(unsigned char)i;
    size_t body=0;
    resume_input(frame,0);
    assert(!read_resume(request,&body) && !interrupt_once);
    const struct { unsigned char event; size_t lo,hi; } cases[]={
        {VIEW_RESUME,0,0},{VIEW_LAST_POINT,9,9},{VIEW_LAST_RANGE,9,9},{VIEW_FOLLOW,14,14},{VIEW_CHAIN,9,9},
        {VIEW_RANGE,1,1},{VIEW_RANGE,1,2},{VIEW_RANGE,14,14},{VIEW_RANGE,256,256},
        {VIEW_EDIT,0,0},{VIEW_BEGIN,0,0},{VIEW_EDIT_RANGE,1,1},
        {VIEW_EDIT_RANGE,9,9},{VIEW_EDIT_RANGE,256,256}
    };
    for (size_t i=0;i<sizeof cases/sizeof *cases;++i) {
        size_t w=cases[i].lo, n=1;
        frame[0]=cases[i].event;
        writer_view=frame[0]==VIEW_EDIT_RANGE || frame[0]==VIEW_BEGIN || frame[0]==VIEW_EDIT;
        if (w) {
            n=5+tuple(frame+5,k,w,k,cases[i].hi);
            if (frame[0]==VIEW_FOLLOW || frame[0]==VIEW_CHAIN) {
                frame[n++]=0x20;
                encode(frame+n,4,1);
                n+=4;
                if (frame[0]==VIEW_CHAIN) {
                    encode(frame+n,2,30);
                    encode(frame+n+2,2,22);
                    n+=4;
                }
            }
            encode(frame+1,4,n-5);
        }
        // An uninterrupted full frame needs one successful read. Also
        // split at every interior byte, including the length prefix.
        for (chunk=0;chunk<n;++chunk) {
            resume_input(frame,n);
            memset(request,0xa5,sizeof request);
            body=SIZE_MAX;
            assert(read_resume(request,&body)==frame[0] && !interrupt_once);
            assert(body==(w ? n-5 : 0) && !memcmp(request,frame,n));
            assert(request[VIEW_REQUEST]==0xa5);
            if (!chunk) assert(calls==2); // EINTR and one successful read.
        }
        if (n<VIEW_REQUEST) {
            frame[n]=VIEW_PARK;
            resume_reject(frame,n+1);
        }
        if (w) resume_reject(frame,n-1);
    }
    writer_view=1;
    frame[0]=VIEW_WRITER_POINT;
    frame[1]=0x20;
    encode(frame+2,4,44);
    encode(frame+6,4,UINT32_MAX);
    for (chunk=0;chunk<10;++chunk) {
        resume_input(frame,10);
        assert(read_resume(request,&body)==VIEW_WRITER_POINT && body==9);
        assert(!memcmp(frame,request,10) && !interrupt_once);
        if (chunk) resume_reject(frame,chunk);
    }
    resume_reject(frame,11);
    writer_view=0;
    resume_reject(frame,10);
    writer_view=1;
    frame[0]=VIEW_RANGE;
    resume_reject(frame,VIEW_REQUEST);
    frame[0]=VIEW_LAST_POINT;
    encode(frame+1,4,49);
    resume_reject(frame,54);
    writer_view=0;
    frame[0]=VIEW_EDIT_RANGE;
    resume_reject(frame,54);
    // EOF after the event, in the length field or before the first
    // body byte cannot be treated as clean shutdown.
    frame[0]=VIEW_LAST_POINT;
    encode(frame+1,4,49);
    for (size_t n=1;n<=5;++n) resume_reject(frame,n);
    // The direct index lookup is not a resume, even with a valid body.
    frame[0]=VIEW_LAST_INDEX_ROW;
    resume_reject(frame,5+tuple(frame+5,k,9,k,9));
    const unsigned char bad[]={0,VIEW_PARK,VIEW_STALE,VIEW_EDIT,VIEW_BEGIN};
    for (size_t i=0;i<sizeof bad;++i) {
        frame[0]=bad[i];
        resume_reject(frame,1);
    }
    const struct { unsigned char event; unsigned n; } lengths[]={
        {VIEW_LAST_POINT,48},{VIEW_LAST_POINT,50},{VIEW_LAST_RANGE,48},{VIEW_LAST_RANGE,50},
        {VIEW_CHAIN,VIEW_CHAIN_BYTES-1},{VIEW_CHAIN,VIEW_CHAIN_BYTES+1},
        {VIEW_FOLLOW,VIEW_FOLLOW_BYTES-1},{VIEW_FOLLOW,VIEW_FOLLOW_BYTES+1},
        {VIEW_RANGE,0},{VIEW_RANGE,32},{VIEW_RANGE,544},{VIEW_RANGE,UINT32_MAX}
    };
    header_only=1;
    for (size_t i=0;i<sizeof lengths/sizeof *lengths;++i) {
        frame[0]=lengths[i].event;
        encode(frame+1,4,lengths[i].n);
        resume_reject(frame,5);
    }
    header_only=0;
    if (saved<0) close(STDIN_FILENO);
    else {
        assert(dup2(saved,STDIN_FILENO)==STDIN_FILENO);
        close(saved);
    }
    calls=chunk=0;
    interrupt_once=0;
}

static int scan_input(const unsigned char *key_data,const unsigned char *data,size_t n) {
    unsigned char record[640];
    size_t bytes=tuple(record,key_data,9,data,n)-sizeof header;
    memcpy(range_input,record+sizeof header,bytes);
    pending=-1;
    cursor=stop=range_at=0;
    range_end=bytes;
    int status=(int)sql_scan_cells();
    assert(range_at==bytes-2);
    return status;
}

static void row_bounds(void) {
    unsigned char buf[16];
    const unsigned ids[]={1,127,128,UINT32_MAX};
    const unsigned keys[]={0,1,255,256,65535,65536,0x7fffffff,0x80000000,UINT32_MAX};
    for (size_t j=0;j<sizeof ids/sizeof *ids;++j) {
        table_id=ids[j];
        for (size_t i=0;i<sizeof keys/sizeof *keys;++i) {
            row_key(lower,keys[i]);
            row_key(upper,i+1<sizeof keys/sizeof *keys ? keys[i+1] : keys[i]);
            for (size_t off=0;off<8;++off) {
                unsigned char *p=buf+off;
                for (int hi=0;hi<2;++hi) {
                    memcpy(p,hi ? upper : lower,9);
                    assert(row_in_range(p));
                    for (unsigned bit=0;bit<72;++bit) {
                        p[bit/8]^=1u<<(bit%8);
                        assert(row_in_range(p)==(memcmp(p,lower,9)>=0 && memcmp(p,upper,9)<=0));
                        p[bit/8]^=1u<<(bit%8);
                    }
                }
            }
        }
    }
}

static void full_scan_copy(void) {
    unsigned char record[64],k[9],v[]={1,1,0,0,0,0,7};
    protocol=5;
    statement=SELECT_K;
    layout=1;
    field_count=2;
    primary=1;
    table_id=1234567;
    fields[0]=(Field){.id=1};
    fields[1]=(Field){.id=2,.flags=2};
    row_key(lower,0);
    row_key(upper,UINT32_MAX);
    row_key(k,42);
    size_t n=tuple(record,k,9,v,sizeof v)-sizeof header-2;
    assert(!sql_setup(0,0,0));
    sql_need(1);
    sql_need(0);
    assert(scan_input(k,v,sizeof v)==1 && full_row.stride==n);
    for (size_t offset=0;offset<8;++offset) {
        unsigned char *p=range_input+offset;
        memcpy(p,record+sizeof header,n);
        range_at=offset;
        for (size_t cut=0;cut<n;++cut) {
            range_end=offset+cut;
            assert(!capture_buffered_row() && range_at==offset);
        }
        range_end=offset+n;
        for (unsigned i=0;i<22*8;++i) {
            if (i>=11*8 && i<15*8) continue;
            p[i/8]^=1u<<(i%8);
            assert(!capture_buffered_row() && range_at==offset);
            p[i/8]^=1u<<(i%8);
        }
        pending=1;
        assert(!capture_buffered_row() && range_at==offset);
        pending=-1;
        stop=1;
        assert(!capture_buffered_row() && range_at==offset);
        stop=0;
        encode(p+11,4,offset ? UINT32_MAX : 0);
        assert(capture_buffered_row() && range_at==range_end && sql_cell(0)==7);
        assert(sql_cell(1)==(offset ? UINT32_MAX : 0));
    }
    k[1]^=1;
    assert(scan_input(k,v,sizeof v)==INTERNAL);
    k[1]^=1;
    v[2]=1;
    assert(scan_input(k,v,3)==1 && sql_cell(0)==SQL_NULL);
    v[2]=0;
    assert(scan_input(k,v,sizeof v)==1 && sql_cell(0)==7);
    assert(!sql_setup(0,0,0));
    sql_need(1);
    assert(scan_input(k,v,sizeof v)==1);
    assert(sql_scan_value(0)==SQL_NULL+1+INTERNAL && sql_scan_value(128)==SQL_NULL+1+INTERNAL);
    for (unsigned i=0;i<2;++i) {
        range_at=0;
        range_end=n;
        memcpy(range_input,record+sizeof header,n);
        encode(range_input+11,4,i ? UINT32_MAX : 0);
        assert(sql_scan_value(1)==(i ? UINT32_MAX : 0) && range_at==n);
    }
    range_at=0;
    range_end=2;
    memset(range_input,255,2);
    assert(sql_scan_value(1)==SQL_NULL+1);
    row_key(lower,42);
    assert(!sql_setup(0,0,0));
    sql_need(1);
    assert(scan_input(k,v,sizeof v)==1 && full_row.stride==n);
    row_key(k,41);
    assert(scan_input(k,v,sizeof v)==INTERNAL);
    row_key(upper,43);
    assert(!sql_setup(0,0,0));
    sql_need(1);
    for (unsigned i=41;i<=44;i++) {
        row_key(k,i);
        int inside=i==42 || i==43;
        assert(scan_input(k,v,sizeof v)==(inside ? 1 : INTERNAL));
        range_at=0;
        assert(capture_buffered_row()==inside);
        assert(range_at==(inside ? n : 0));
        if (inside) assert(sql_cell(1)==i);
    }
    const uint32_t bounds[][2]={{0,0},{UINT32_MAX,UINT32_MAX},{1,UINT32_MAX},
                                {0,UINT32_MAX-1},{UINT32_MAX,0},{10,9}};
    const uint32_t keys[]={0,1,9,10,UINT32_MAX-1,UINT32_MAX};
    for (unsigned i=0;i<sizeof bounds/sizeof *bounds;++i) {
        row_key(lower,bounds[i][0]);
        row_key(upper,bounds[i][1]);
        assert(!sql_setup(0,0,0) && !full_row.stride);
        sql_need(1);
        assert(prepare_full_row());
        for (unsigned j=0;j<sizeof keys/sizeof *keys;++j) {
            range_at=0;
            range_end=n;
            memcpy(range_input,record+sizeof header,n);
            encode(range_input+11,4,keys[j]);
            int inside=keys[j]>=bounds[i][0] && keys[j]<=bounds[i][1];
            assert(capture_buffered_row()==inside && range_at==(inside ? n : 0));
            if (inside) assert(sql_cell(1)==keys[j]);
        }
        sql_need(0);
        assert(!full_row.stride && !full_row.bytes);
    }
    range_at=range_end=0;
}

static void scan_projection(int entire) {
    unsigned char k[9],v[540];
    protocol=5;
    statement=SELECT_K;
    table_id=42;
    row_key(k,11);
    row_key(lower,entire ? 0 : 10);
    row_key(upper,entire ? UINT32_MAX : 12);
    for (unsigned count=1;count<=128;++count) {
        field_count=count;
        for (unsigned pk=0;pk<count;++pk) {
            primary=pk;
            layout=(pk+count)%2 ? 1 : 512;
            size_t prefix=layout==1 ? 2 : 5;
            size_t n=prefix+(count+7)/8;
            memset(v,0,sizeof v);
            if (layout==1) v[0]=v[1]=1;
            else { v[0]=2; encode(v+1,4,layout); }
            for (unsigned i=0;i<count;++i) {
                fields[i]=(Field){.flags=i==pk ? 2 : 0};
                if (i!=pk) { encode(v+n,4,UINT32_MAX-i); n+=4; }
            }
            assert(!sql_setup(0,0,0));
            assert(!full_row.bytes);
            assert(scan_input(k,v,n)==1); // COUNT(*) needs no column.
            for (unsigned i=count;i>0;--i) sql_need(i-1);
            assert(!full_row.bytes && !capture_buffered_row());
            assert(scan_input(k,v,n)==1);
            assert(full_row.stride && full_row.low==(entire ? 0u : 10u) &&
                   full_row.span==(entire ? UINT32_MAX : 2u));
            assert(scan_input(k,v,n)==1);
            for (unsigned i=0;i<count;++i) assert(sql_cell(i)==(i==pk ? 11 : UINT32_MAX-i));
            // The projection can outlive the borrowed bytes of a row.
            row_key(k,12);
            assert(scan_input(k,v,n)==1 && sql_cell(pk)==12);
            row_key(k,11);
            assert(!sql_setup(0,0,0));
            sql_need(pk);
            sql_need(pk);
            assert(scan_input(k,v,n)==1 && sql_cell(pk)==11 && needed==1);
            range_at=0;
            assert(sql_scan_value(pk)==11 && range_at==range_end-2);
            assert(sql_cell(pk)==11);
            reset_buffers();
            assert(!full_row.bytes);
            range_at=0;
            assert(!capture_buffered_row() && !range_at);
            assert(scan_input(k,v,n-1)==INTERNAL && scan_input(k,v,n+1)==INTERNAL);
            v[1]^=1;
            assert(scan_input(k,v,n)==INTERNAL);
            v[1]^=1;
            v[0]^=1;
            assert(scan_input(k,v,n)==INTERNAL);
            v[0]^=1;
            v[prefix+pk/8]|=1u<<(pk%8);
            assert(scan_input(k,v,n)==INTERNAL);
            if (count==1) continue;
            unsigned last=count-1-(pk==count-1);
            v[prefix+pk/8]=0;
            v[prefix+last/8]=1u<<(last%8);
            fields[last].flags=1; // Unreferenced NOT NULL column.
            assert(scan_input(k,v,n-4)==INTERNAL);
            fields[last].flags=0;
            sql_need(last);
            assert(scan_input(k,v,n-4)==1 && sql_cell(last)==SQL_NULL && sql_cell(pk)==11);
            v[prefix+last/8]=0;
            encode(v+n-4,4,333);
            assert(scan_input(k,v,n)==1 && sql_cell(last)==333 && sql_cell(pk)==11);
            assert(!sql_setup(0,0,0));
            sql_need(last);
            encode(v+n-4,4,444);
            assert(scan_input(k,v,n)==1 && sql_cell(last)==444);
            v[0]^=1;
            assert(scan_input(k,v,n)==INTERNAL);
            v[0]^=1;
            assert(scan_input(k,v,n-1)==INTERNAL && scan_input(k,v,n+1)==INTERNAL);
        }
    }
    // Keep the row valid. An invalid layout would mask a missing bound.
    row_key(lower,10);
    row_key(upper,12);
    field_count=layout=1;
    primary=0;
    const unsigned char valid[]={1,1,0};
    assert(!sql_setup(0,0,0));
    sql_need(0);
    for (unsigned i=9;i<=13;++i) {
        row_key(k,i);
        int found=scan_input(k,valid,sizeof valid);
        if (i==9 || i==13) assert(found==INTERNAL);
        else assert(found==1 && sql_cell(0)==i);
    }
    range_at=range_end=0;
}

// An active writer sends exactly one point, even when rebinding fails,
// the child exits partway through COPY or the original deadline passes.
static void writer_hint(void) {
    for (int fault=0;fault<10;fault++) {
        clear_changes();
        connect_engine();
        writer_input=dup(link_fd);
        assert(writer_input>=0);
        statement=UPDATE_K;
        writer_view=1;
        role=2;
        tx=ACTIVE;
        protocol=5;
        base_seq=17;
        db_token=9;
        deadline=now_ms()+60000;
        request=json_object_new_object();
        const char *sql="update t set v=8 where k=1";
        put(request,"sql",str(sql));
        range_lo_at=range_hi_at=strlen(sql)-1;
        uncached_input=0;
        unsigned char k[9]={0x20,0,0,0,1},frame[PRIMARY_FRAME],received[10];
        encode(k+5,4,2147483649ULL);
        frame[0]=4;
        encode(frame+1,4,tuple(frame+5,k,9,k,9));
        assert(submit_range(frame,sizeof frame,0));
        assert(transfer(peer,received,sizeof received,0) && received[0]==VIEW_WRITER_POINT && !memcmp(received+1,k,9));
        complete_read_ahead(1);
        assert(ahead.phase==RANGE_READY && ahead.digits.lo);
        json_object_put(request);
        request=json_object_new_object();
        put(request,"sql",str("update t set v=8 where k=123"));
        const char *next=string_field(request,"sql");
        prepare_statement(next,0,NULL);
        if (fault==4) ++base_seq;
        if (fault==5) ++db_token;
        if (fault==6) role=1;
        if (fault==7) deadline=now_ms();
        if (fault==8) isolated=1;
        if (fault==9) ++ahead.worker;
        start_read_ahead(next,0);
        if (fault<4) {
            assert(ahead.phase==RANGE_SENT && transfer(peer,received,sizeof received,0));
            encode(k+5,4,2147483771ULL);
            encode(frame+1,4,tuple(frame+5,k,9,k,9));
            assert(received[0]==VIEW_WRITER_POINT && !memcmp(received+1,k,9));
            if (!fault || fault==1) {
                if (fault) frame[LOW_DIGITS]^=1;
                assert(submit_range(frame,sizeof frame,0)==!fault);
                assert(ahead.phase==(fault ? RANGE_SENT : RANGE_PROPOSED));
            } else if (fault==2) {
                assert(transfer(peer,(void *)header,10,1) && !shutdown(peer,SHUT_WR));
                assert(base_range(k,9,k,9)==INTERNAL);
            } else {
                statement_output();
                uint64_t status=0;
                // The pending input never made it into the plan. No response
                // can be accepted and the entire transaction must fail.
                close(link_fd);
                link_fd=-1;
                Json *answer=finish_statement(&status,NULL);
                assert(status==INTERNAL && tx==FAILED && !request && ahead.phase==RANGE_NONE);
                json_object_put(answer);
                assert(!recv(peer,frame,1,0));
                close(peer);
                sql_reset();
                continue;
            }
        } else assert(ahead.phase==RANGE_NONE);
        assert(recv(peer,frame,1,MSG_DONTWAIT)<0 && errno==EAGAIN);
        isolated=0;
        release_statement();
        disconnect_engine();
        sql_reset();
    }
    role=protocol=0;
}

int main(void) {
    writer_hint();
    resume_tests();
    combined(0);
    combined(1);
    stream();
    wide();
    malformed();
    check_many_rows();
    catalog_lengths();
    catalog_stream();
    index_values();
    point_end();
    buffered_header();
    buffered_update();
    buffered_select();
    failed_batch();
    range_release();
    join_release();
    join_chain();
    index_release();
    index_seek_release();
    row_bounds();
    scan_projection(0);
    scan_projection(1);
    full_scan_copy();
    return 0;
}
