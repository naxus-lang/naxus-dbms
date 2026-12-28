// Exercise the actual statement state without a socket or storage engine.
#include <assert.h>
#include "src/sql/session.c"

static void contextual_words(void) {
    char text[64];
    protocol=5;
    for (size_t i=0;i<sizeof words/sizeof *words;++i) {
        size_t n=strlen(words[i]);
        assert(n>=2 && n+2<=sizeof text && n<sizeof *words);
        for (size_t j=0;j<n;++j) text[j]=j%2 ? words[i][j] : toupper((unsigned char)words[i][j]);
        text[n]=0;
        scan=(struct scanner){.s=text,.at=n,.kind=IDENT};
        assert(sql_word()==(i<8 ? 0 : i) && scan.at==n);
        assert(sql_keyword(i)==1 && !scan.kind);
        text[n]='_';
        scan=(struct scanner){.s=text,.kind=IDENT};
        for (size_t k=1;k<=n+1;++k) {
            scan.at=k;
            size_t expected=0;
            for (size_t j=8;j<sizeof words/sizeof *words;++j)
                if (word(&scan,words[j])) { expected=j; break; }
            assert(sql_word()==expected);
        }
    }
    memset(text,'a',sizeof text);
    scan=(struct scanner){.s=text,.at=63,.kind=IDENT};
    assert(!sql_word());
    scan=(struct scanner){0};
    protocol=2;
}

static const char *body;
static int read_part_test(void *p,size_t n) {
    static int header_next=1;
    if (header_next) {
        uint32_t h=htonl((uint32_t)strlen(body));
        assert(n==sizeof h);
        memcpy(p,&h,n);
    } else {
        assert(n==strlen(body));
        memcpy(p,body,n);
    }
    header_next=!header_next;
    return 1;
}

static void framed_objects(void) {
    body="{\"id\":\"日本語\",\"sql\":\"\\u0000x\"}";
    Json *first=receive_frame(read_part_test);
    assert(first && !strcmp(string_field(first,"id"),"日本語"));
    assert(!string_field(first,"sql") && !string_field(first,"absent"));
    const char *bad[]={"{", "[]","{\"a\":1}{}", "{\"id\":\"\xff\"}", "{\"x\":[[[[[[[[[[[[[0]]]]]]]]]]]]]}"};
    for (size_t i=0;i<sizeof bad/sizeof *bad;++i) {
        body=bad[i];
        assert(!receive_frame(read_part_test));
        body="{\"id\":\"b\",\"sql\":\"select 1\"}";
        Json *second=receive_frame(read_part_test);
        assert(second && !strcmp(string_field(second,"id"),"b"));
        assert(!strcmp(string_field(second,"sql"),"select 1"));
        json_object_put(second);
    }
    assert(!strcmp(string_field(first,"id"),"日本語"));
    json_object_put(first);
}

static void check_plain(char *s) {
    size_t n=strlen(s);
    size_t complete=(size_t)(strrchr(s,'}')-s)+1;
    for (size_t i=0;i<n;++i) {
        Json *prefix=plain_execute((const unsigned char *)s,i,NULL);
        assert(!!prefix==(i>=complete));
        json_object_put(prefix);
    }
    Json *obj=plain_execute((const unsigned char *)s,n,NULL);
    body=s;
    Json *reference=receive_frame(read_part_test);
    assert(obj && reference && json_object_equal(obj,reference));
    json_object_put(reference);
    json_object_put(obj);
    for (size_t i=0;i<n;++i) {
        char old=s[i];
        for (unsigned j=0;j<256;++j) {
            s[i]=(char)j;
            obj=plain_execute((const unsigned char *)s,n,NULL);
            if (obj) {
                assert(j);
                reference=receive_frame(read_part_test);
                assert(reference && json_object_equal(obj,reference));
                json_object_put(reference);
                json_object_put(obj);
            }
        }
        s[i]=old;
    }
}

static size_t packet(unsigned char *dst,const char *text) {
    size_t n=strlen(text);
    uint32_t wire=htonl((uint32_t)n);
    memcpy(dst,&wire,4);
    memcpy(dst+4,text,n);
    return n+4;
}

static void compare_request_lengths(const char *input) {
    char padded[MAX_SQL+258];
    size_t len=strlen(input);
    assert(len<=MAX_SQL+256);
    memcpy(padded,input,len);
    for (size_t n=MAX_SQL+256;n<=MAX_SQL+257;++n) {
        memset(padded+len,' ',n-len);
        padded[n]=0;
        body=padded;
        protocol=4;
        Json *strict=receive_frame(read_part_test);
        protocol=5;
        Json *current=receive_frame(read_part_test);
        assert(strict && current && json_object_equal(strict,current));
        json_object_put(strict);
        json_object_put(current);
    }
    body=NULL;
}

static void request_frames(void) {
    char a[]="{\"v\":5,\"id\":\"1\",\"op\":\"execute\",\"sql\":\"select 'a'\"}";
    char b[]=" \r{\n\"sql\" : \"select 3\", \"id\" : \"2\", \"op\" : \"execute\", \"v\" : 5 } \t";
    check_plain(a);
    check_plain(b);
    const char *utf="{\"op\":\"execute\",\"v\":5,\"id\":\"日本語\\n\",\"sql\":\"select 4\"}";
    assert(!plain_execute((const unsigned char *)utf,strlen(utf),NULL));
    unsigned char all[512];
    size_t n=packet(all,a), first_bytes=n;
    n+=packet(all+n,b);
    n+=packet(all+n,utf);
    role=1;
    compare_request_lengths(b);
    compare_request_lengths(utf);
    compare_request_lengths("{\"v\":5,\"id\":\"x\",\"op\":\"execute\",\"sql\":\"select \\u0033\"}");
    compare_request_lengths("{\"v\":5,\"id\":\"x\",\"id\":\"y\",\"op\":\"execute\",\"sql\":\"select 3\"}");
    for (size_t cut=0;cut<=n;++cut) {
        int fd[2];
        assert(!socketpair(AF_UNIX,SOCK_STREAM,0,fd));
        channel=fd[0];
        protocol=5;
        assert(write(fd[1],all,cut)==(ssize_t)cut);
        assert(write(fd[1],all+cut,n-cut)==(ssize_t)(n-cut));
        assert(!shutdown(fd[1],SHUT_WR));
        Json *first=receive_json();
        // EOF on the writing half must not hide the next request from
        // the worker's pre-WAL socket check, regardless of how it arrived.
        unsigned char next[512];
        ssize_t ready=recv(channel,next,sizeof next,MSG_PEEK|MSG_DONTWAIT);
        assert(ready>0 && ready<=(ssize_t)(n-first_bytes));
        assert(!memcmp(next,all+first_bytes,(size_t)ready));
        tx=ACTIVE;
        tx_protocol=5;
        deadline=now_ms()+5000;
        PlainExecute fields={0};
        Json *second=read_frame(read_channel,&fields);
        assert(fields.id && fields.sql && fields.id==string_field(second,"id"));
        assert(fields.sql==string_field(second,"sql") && json_object_object_length(second)==2);
        assert(!get(second,"v") && !get(second,"op"));
        tx=IDLE;
        if (cut%2) protocol=4;
        Json *third=receive_json();
        assert(first && second && third && !receive_json());
        assert(!strcmp(string_field(first,"id"),"1"));
        assert(!strcmp(string_field(second,"id"),"2"));
        assert(!strcmp(string_field(third,"id"),"日本語\n"));
        json_object_put(first);
        json_object_put(second);
        json_object_put(third);
        assert(!close(fd[0]) && !close(fd[1]));
    }
    channel=-1;
    role=0;
}

static void retained_text(void) {
    const unsigned char first[]="{\"v\":5,\"op\":\"execute\",\"id\":\"first\",\"sql\":\"select 1\"}";
    const unsigned char other[]="{\"id\":\"new\",\"sql\":\"select 1\",\"op\":\"execute\",\"v\":5}";
    Json *a=plain_execute(first,sizeof first-1,NULL);
    ahead.text=json_object_get(get(a,"sql"));
    ahead.phase=RANGE_READY;
    PlainExecute fields={0};
    Json *b=plain_execute(other,sizeof other-1,&fields);
    assert(fields.id==string_field(b,"id") && fields.id_size==3);
    assert(fields.sql==string_field(b,"sql") && fields.sql_size==8);
    Json *answer=response_value(json_object_get(get(b,"id")),NULL);
    assert(string_field(answer,"id")==fields.id);
    assert(get(b,"sql")==ahead.text);
    assert(!strcmp(string_field(b,"id"),"new"));
    assert(!matching_sql((const unsigned char *)"select 2",8));
    assert(!matching_sql((const unsigned char *)"select 1 ",9));
    assert(!matching_sql((const unsigned char *)"select ",7));
    ahead.phase=RANGE_SENT;
    assert(!matching_sql((const unsigned char *)"select 1",8));
    json_object_put(a);
    forget_range();
    assert(!strcmp(string_field(b,"sql"),"select 1"));
    json_object_put(b);
    assert(!strcmp(string_field(answer,"id"),"new"));
    json_object_put(answer);
}

int main(void) {
    retained_text();
    request_frames();
    framed_objects();
    contextual_words();
    const size_t budget=QUERY_BYTES-QUERY_RESERVE;
    field_count=3;
    table_id=1;
    fields[0].name=17;
    assert(!sql_keep_source(0,3));
    size_t first=(sizeof(Source)+3*sizeof(Field)+7)&~(size_t)7;
    assert(!sql_setup(0,0,0) && !arena && source_bytes==first);
    assert(sql_source(0,4)==17);
    assert(sql_keep_source(0,1)==INTERNAL);
    assert(sql_keep_source(SOURCE_SLOTS,1)==LIMIT);
    release_statement();
    assert(!arena && !sources[0] && !source_end && !source_bytes);

    // Force nonzero storage on both sides of the arena. No reliance on
    // fresh OS pages, even for alignment padding or a reused query block.
    unsigned char *first_row=allocate_query(9);
    assert(first_row && arena_used==16);
    memset(arena,0x5a,budget);
    unsigned char *keep=workspace_bytes(11,1);
    assert(keep==arena+budget-16 && retained_bytes==16);
    for (unsigned i=0;i<16;++i) assert(!keep[i]);
    keep[0]=42;
    assert(!sql_setup(0,0,0));
    assert(allocate_query(17)==first_row && arena_used==24);
    for (unsigned i=0;i<24;++i) assert(!first_row[i]);
    assert(first_row[24]==0x5a && keep[0]==42);

    // Reserving the left-row directory must not clear unused slots.
    // Only initialized pointers and freshly written columns are readable.
    memset(arena,0x5a,QUERY_ROWS*sizeof *saved+4096);
    assert(!sql_setup(0,0,2) && !nsaved && !left_count);
    assert(arena_used==QUERY_ROWS*sizeof *saved && arena[arena_used-1]==0x5a);
    for (unsigned i=0;i<128;++i) {
        sql_need(128+i);
        sql_need(127-i);
        sql_need(127-i);
        cells[i]=i ? i : SQL_NULL;
    }
    assert(left_count==128 && needed==256 && !sql_save_left());
    for (unsigned i=0;i<256;++i) cells[i]=1000+i;
    assert(!sql_save_left());
    sql_match(1);
    assert(!sql_left(0) && cells[0]==SQL_NULL);
    for (unsigned i=1;i<128;++i) assert(cells[i]==i);
    for (unsigned i=128;i<256;++i) assert(cells[i]==1000+i);
    assert(sql_left(1));
    for (unsigned i=0;i<128;++i) assert(cells[i]==1000+i);
    assert(!sql_setup(0,0,1) && !left_count && !nsaved);
    sql_need(128);
    assert(!sql_save_left() && !sql_left(0) && !left_count);
    assert(keep[0]==42 && arena_used==QUERY_ROWS*sizeof *saved+sizeof(SavedRow));
    for (unsigned i=1;i<QUERY_ROWS;++i) assert(!sql_save_left());
    assert(held==QUERY_ROWS && sql_save_left()==LIMIT);
    sql_match(QUERY_ROWS-1);
    assert(sql_left(QUERY_ROWS-1) && !sql_left(0) && keep[0]==42);
    assert(!sql_setup(0,0,0) && !saved && !arena_used);
    size_t available_left=budget-retained_bytes-QUERY_ROWS*sizeof *saved;
    assert(workspace_bytes(available_left,1));
    assert(!sql_setup(0,0,2) && sql_save_left()==LIMIT && !nsaved);
    assert(keep[0]==42);
    assert(!sql_setup(0,0,0) && workspace_bytes(8,1));
    assert(sql_setup(0,0,1)==LIMIT && keep[0]==42);
    release_statement();

    // A constant outer SELECT can leave gaps before a subquery's bindings.
    field_count=128;
    fields[127].name=23;
    assert(!sql_keep_source(2,5));
    field_count=3;
    assert(!sql_keep_source(SOURCE_SLOTS-1,6));
    assert(!sources[0] && sql_source(2,131)==23 && !arena);
    // A scalar aggregate uses exactly one group and no key lookup arrays.
    assert(!sql_setup(0,2,0) && !sql_bucket());
    size_t scalar=sizeof(Group)+4*sizeof(uint64_t);
    assert(arena_used==scalar && sql_groups()==1 && !buckets && !group_list);
    assert(!sql_acc(0) && !sql_acc(3));
    sql_put_acc(0,42);
    sql_put_acc(3,17);
    sql_group(0);
    assert(sql_acc(0)==42 && sql_acc(3)==17);
    sql_put_pair(2,3,UINT64_MAX);
    assert(sql_acc(0)==42 && !sql_acc(1) && sql_acc(2)==3 && sql_acc(3)==UINT64_MAX);
    assert(sql_member(1,5,2,1)==0);
    // A keyed block can reuse the same memory before another scalar block.
    assert(!sql_setup(1,1,0));
    group_key[0]=7;
    assert(!sql_bucket() && !sql_acc(0));
    sql_put_acc(0,11);
    group_key[0]=9;
    assert(!sql_bucket() && !sql_acc(0) && sql_groups()==2);
    sql_put_acc(1,13);
    sql_group(0);
    sql_restore_key(0,3);
    assert(sql_cell(3)==7 && sql_acc(0)==11 && !sql_acc(1));
    sql_group(1);
    sql_restore_key(0,3);
    assert(sql_cell(3)==9 && !sql_acc(0) && sql_acc(1)==13);
    group_key[0]=7;
    assert(!sql_bucket() && sql_acc(0)==11);
    assert(!sql_setup(2,0,0));
    group_key[0]=42;
    group_key[1]=SQL_NULL;
    assert(!sql_bucket());
    sql_group(0);
    sql_restore_key(0,0);
    sql_restore_key(1,1);
    assert(sql_cell(0)==42 && sql_cell(1)==SQL_NULL);
    assert(!sql_setup(0,1,0) && !sql_bucket());
    assert(!buckets && !group_list && !sql_acc(0) && sql_member(1,5,2,0)==1);
    assert(sql_keep_source(3,1)==INTERNAL);
    assert(!sql_setup(0,0,1) && !sql_save_left());
    assert(!sql_left(0));
    sql_match(0);
    assert(sql_left(0));
    assert(!sql_setup(0,0,1) && !sql_save_left() && !sql_left(0));
    assert(sql_member(1,5,2,0)==1);
    assert(!sql_setup(0,0,0) && !arena_used);
    size_t available=budget-source_bytes-retained_bytes;
    assert(!allocate_query(available+1));
    assert(allocate_query(available));
    assert(!allocate_query(1) && !workspace_bytes(1,1));
    assert(!sql_setup(0,2,0) && allocate_query(available-scalar+8));
    assert(sql_bucket()==LIMIT && !sql_groups());
    assert(sql_member(1,5,2,0)==1 && sql_source(2,131)==23);
    release_statement();
    assert(!arena && !arena_used && !retained_bytes && !source_bytes && !source_end);
    assert(!members && !sources[2] && !sources[SOURCE_SLOTS-1]);
    assert(!sql_member(1,5,2,0));
    release_statement();
    return 0;
}
