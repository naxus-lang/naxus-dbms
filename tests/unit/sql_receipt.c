// A preflight result belongs to exactly one statement and cannot turn a
// failed or interrupted commit into a successful response.
#include <assert.h>
#include <errno.h>
#include <string.h>
#include <unistd.h>
#include <json-c/json.h>

static size_t encodings;
static const char *encode_counted(struct json_object *obj,int flags) {
    ++encodings;
    return json_object_to_json_string_ext(obj,flags);
}

static const char *encoded_size(struct json_object *obj,int flags,size_t *length) {
    ++encodings;
    return json_object_to_json_string_length(obj,flags,length);
}

static unsigned char wire[4+65536];
static size_t sent_bytes, fail_at, calls;
static ssize_t capture(int fd,const void *buf,size_t n) {
    if (fd!=98) return write(fd,buf,n);
    if (!calls++) { errno=EINTR; return -1; }
    if (sent_bytes==fail_at) { errno=EIO; return -1; }
    if (n>3) n=3;
    if (n>fail_at-sent_bytes) n=fail_at-sent_bytes;
    assert(n && sent_bytes+n<=sizeof wire);
    memcpy(wire+sent_bytes,buf,n);
    sent_bytes+=n;
    return (ssize_t)n;
}
enum { NO_FAILURE, ROW_ALLOC, VALUE_ALLOC, ARRAY_ADD };
static int fail_result;
static struct json_object *try_array(int n) {
    return fail_result==ROW_ALLOC ? NULL : json_object_new_array_ext(n);
}
static struct json_object *try_integer(int64_t n) {
    return fail_result==VALUE_ALLOC ? NULL : json_object_new_int64(n);
}
static int try_add(struct json_object *a,struct json_object *v) {
    return fail_result==ARRAY_ADD ? -1 : json_object_array_add(a,v);
}
static int drop_string;
static struct json_object *try_string(const char *s,int n) {
    if (drop_string && !--drop_string) return NULL;
    return json_object_new_string_len(s,n);
}
#define json_object_new_string_len try_string
#define json_object_new_array_ext try_array
#define json_object_new_int64 try_integer
#define json_object_array_add try_add
#define write capture
#define json_object_to_json_string_ext encode_counted
#define json_object_to_json_string_length encoded_size
#include "src/sql/session.c"
#undef json_object_to_json_string_ext
#undef json_object_to_json_string_length
#undef write
#undef json_object_new_array_ext
#undef json_object_new_string_len
#undef json_object_new_int64
#undef json_object_array_add

static void check_wire(Json *r,uint64_t code,const Receipt *saved,Json *expected,size_t cut) {
    assert(!admitted.owner && !admitted.body && !admitted.length);
    // Error replies encode the same object again, invalidating its buffer.
    const char *encoded=json_object_to_json_string_ext(expected,JSON_C_TO_STRING_PLAIN);
    size_t n=strlen(encoded);
    char body[MAX_FRAME];
    assert(n<=sizeof body);
    memcpy(body,encoded,n);
    uint32_t header=htonl((uint32_t)n);
    if (!code) assert(saved->owner==r && saved->length==n && !memcmp(saved->body,body,n));
    sent_bytes=calls=0;
    channel=98;
    fail_at=cut;
    encodings=0;
    assert(reply_statement(r,code,saved)==(cut>=4+n));
    assert(encodings==(code ? 1u : 0u));
    assert(sent_bytes==(cut<4+n ? cut : 4+n));
    assert(!memcmp(wire,&header,sent_bytes<4 ? sent_bytes : 4));
    if (sent_bytes>4) assert(!memcmp(wire+4,body,sent_bytes-4));
    json_object_put(expected);
    channel=-1;
}

static void pending_update(void) {
    assert(!admitted.owner && !request);
    protocol=5;
    writer_view=1;
    request=json_object_new_object();
    put(request,"id",str("receipt"));
    start_statement("update t set v=v+1 returning v",0,NULL);
    assert(statement==UPDATE_K);
    db_token=73;
    base_seq=99;
    operations=affected=projected=1;
    add(columns,str("v"));
    Json *values=json_object_new_array();
    add(values,json_object_new_int(42));
    add(rows,values);
}

static void receipt(int kind,uint64_t result,size_t cut) {
    pending_update();
    if (kind==COMMIT_K) {
        tx=ACTIVE;
        projected=0;
    }
    statement=kind;
    if (kind==CREATE_K) projected=0;
    put(request,"id",str("receipt\\\"\n"));
    Json *original=success();
    assert(admit() && admitted.owner);
    Receipt saved=admitted;
    if (!result) parked_view=1;
    uint64_t status=result;
    Json *response=finish_statement(&status,NULL);
    assert(!admitted.owner && status==result && !request);
    assert(!strcmp(string_field(response,"id"),"receipt\\\"\n"));
    if (!result) {
        assert(response==saved.owner && json_object_get_boolean(get(response,"ok")));
        assert(!strcmp(string_field(response,"outcome"),"committed"));
        assert(!strcmp(string_field(get(response,"before"),"seq"),"99"));
        assert(!strcmp(string_field(get(response,"generation"),"seq"),"100"));
        assert(!strcmp(string_field(response,"tx"),"idle") && tx==IDLE);
        if (kind==UPDATE_K) assert(json_object_array_length(get(response,"rows"))==1);
    } else {
        assert(!json_object_get_boolean(get(response,"ok")));
        assert(!get(response,"rows") && !get(response,"generation") && !get(response,"before"));
        assert(!strcmp(string_field(response,"outcome"),result==UNKNOWN ? "unknown" : "not_committed"));
        assert(!json_object_get_boolean(get(get(response,"error"),"retryable")));
        if (kind==COMMIT_K) assert(tx==FAILED);
        json_object_put(original);
        original=json_object_get(response);
    }
    check_wire(response,status,&saved,original,cut);
    sql_reset();
    assert(!reap());
}

static void size_limit(size_t limit) {
    pending_update();
    add(rows,str(""));
    Json *r=success();
    size_t n=strlen(json_object_to_json_string_ext(r,JSON_C_TO_STRING_PLAIN));
    json_object_put(r);
    assert(n<limit);
    char content[MAX_FRAME];
    memset(content,'x',sizeof content);
    json_object_array_put_idx(rows,1,json_object_new_string_len(content,(int)(limit-n)));
    int fits_frame=limit<=MAX_FRAME;
    assert(admit()==fits_frame && !!admitted.owner==fits_frame);
    Receipt saved=admitted;
    Json *original=fits_frame ? success() : NULL;
    uint64_t status=fits_frame ? 0 : LIMIT;
    if (!status) parked_view=1;
    Json *answer=finish_statement(&status,NULL);
    assert(!admitted.owner && status==(fits_frame ? 0 : LIMIT));
    if (fits_frame) assert(saved.length==limit);
    else {
        assert(!get(answer,"rows"));
        original=json_object_get(answer);
    }
    check_wire(answer,status,&saved,original,SIZE_MAX);
    assert(!reap());
}

static void select_reply(size_t length,uint64_t error,size_t cut) {
    assert(tx==IDLE && !request && !admitted.owner);
    protocol=5;
    request=json_object_new_object();
    put(request,"id",str("read\\\"\n"));
    start_statement("select v from t where k=10",0,NULL);
    assert(statement==SELECT_K);
    db_token=73;
    base_seq=99;
    add(columns,str("v"));
    reusable_view=1;
    encodings=0;
    prepare_range_reply();
    assert(range_reply && !has_snapshot && !encodings && !admitted.owner);
    assert(row && !json_object_array_length(row) && !json_object_array_length(rows));
    if (cut==2) ++db_token;
    if (cut==4) ++base_seq;
    parked_view=has_snapshot=1;
    if (length) {
        Json *values=json_object_new_array();
        add(values,str(""));
        add(rows,values);
        Json *empty=success();
        size_t n=strlen(json_object_to_json_string_ext(empty,JSON_C_TO_STRING_PLAIN));
        json_object_put(empty);
        char text[MAX_FRAME];
        assert(n<length && length-n<=sizeof text);
        memset(text,'v',sizeof text);
        json_object_array_put_idx(values,0,json_object_new_string_len(text,(int)(length-n)));
    }
    Json *expected=success();
    Receipt saved={0};
    uint64_t code=error;
    encodings=0;
    Json *answer=finish_statement(&code,&saved);
    assert(!range_reply && !request && !admitted.owner && encodings==(error ? 0u : 1u));
    assert(code==(length>MAX_FRAME ? LIMIT : error));
    if (code) {
        assert(!saved.owner && !saved.body && !saved.length && !get(answer,"rows"));
        json_object_put(expected);
        expected=json_object_get(answer);
    } else {
        if (length) assert(saved.length==length);
        assert(json_object_array_length(get(answer,"rows"))==(length ? 1u : 0u));
    }
    check_wire(answer,code,&saved,expected,cut);
    assert(!reap());
}

static void text_fields(void) {
    assert(!row);
    sql_result(1,0,1);
    sql_result(1,INT64_MAX,1);
    sql_result(1,(uint64_t)INT64_MIN,1);
    sql_result(1,(uint64_t)-1,1);
    sql_result(1,3,0);
    assert(!strcmp(json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN),
        "[\"0\",\"9223372036854775807\",\"-9223372036854775808\",\"-1\",null]"));
    json_object_put(row);
    row=NULL;
    Json *g=generation_of(UINT64_MAX,0);
    assert(!strcmp(json_object_to_json_string_ext(g,JSON_C_TO_STRING_PLAIN),
        "{\"token\":\"18446744073709551615\",\"seq\":\"0\"}"));
    json_object_put(g);
    Json *a=json_object_new_array();
    Json *v=str("x\n\"\\\t界");
    size_t length=strlen(json_object_to_json_string_ext(v,JSON_C_TO_STRING_PLAIN))+1;
    result_bytes=MAX_FRAME-length;
    assert(!append_row_to(a,json_object_get(v)) && result_bytes==MAX_FRAME);
    result_bytes=MAX_FRAME-length+1;
    assert(append_row_to(a,v)==LIMIT && json_object_array_length(a)==1);
    json_object_put(a);
    result_bytes=0;
}

// Compare early accounting with json-c at digit boundaries, including
// NULL, both boolean spellings, mixed types and a preallocated first row.
static void typed_rows(void) {
    protocol=5;
    request=json_object_new_object();
    put(request,"id",str("sizes"));
    start_statement("select k,v from t",0,NULL);
    column("k","INTEGER");
    column("v","INTEGER");
    reusable_view=1;
    prepare_range_reply();
    assert(row);
    size_t bytes=0;
    for (unsigned i=0;i<40;i++) {
        int64_t v=i<2 ? (i ? INT64_MAX : INT64_MIN) : (i%2 ? -1 : 1);
        if (i>=2) {
            for (unsigned j=0;j<i/2-1;j++) v*=10;
        }
        sql_result(0,(uint64_t)v,1);
        sql_result(0,(uint64_t)(v+(v<0 ? 1 : -1)),1);
        sql_result(3,i%2,1);
        sql_result(0,99,0);
        sql_result(0,0,1);
        char expected[128];
        size_t length=strlen(json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN))+1;
        assert(length<=sizeof expected);
        memcpy(expected,json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN),length);
        encodings=0;
        assert(!sql_output(0) && !encodings && !row);
        assert(!strcmp(expected,json_object_to_json_string_ext(item(rows,i),JSON_C_TO_STRING_PLAIN)));
        bytes+=length;
        assert(result_bytes==bytes);
    }
    for (unsigned i=0;i<128;i++) assert(!sql_result(0,(uint64_t)INT64_MIN,1));
    char wide[128*21+2];
    size_t n=strlen(json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN))+1;
    assert(n==sizeof wide);
    memcpy(wide,json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN),n);
    assert(!sql_output(0) && !strcmp(wide,json_object_to_json_string_ext(item(rows,40),JSON_C_TO_STRING_PLAIN)));
    bytes+=n;
    sql_result(0,10,1);
    sql_result(1,INT64_MAX,1);
    sql_result(2,123,15);
    size_t mixed=strlen(json_object_to_json_string_ext(row,JSON_C_TO_STRING_PLAIN))+1;
    encodings=0;
    assert(!sql_output(0) && encodings==1 && result_bytes==bytes+mixed);
    size_t length=strlen("[-2147483648,2147483647,null]")+1;
    for (unsigned over=0;over<2;over++) {
        result_bytes=MAX_FRAME-length+over;
        sql_result(0,(uint64_t)INT32_MIN,1);
        sql_result(0,INT32_MAX,1);
        sql_result(0,0,0);
        assert(sql_output(0)==(over ? LIMIT : 0));
        assert(result_bytes==MAX_FRAME+over && !row);
        assert(json_object_array_length(rows)==43);
    }
    release_statement();
    assert(!reap());
}

static void result_failure(void) {
    protocol=5;
    for (int i=0;i<6;i++) {
        request=json_object_new_object();
        put(request,"id",str("failure"));
        start_statement("select k from t",0,NULL);
        column("k","INTEGER");
        uint64_t code;
        if (i<3) {
            if (i) assert(!sql_result(0,1,1));
            fail_result=i==0 ? ROW_ALLOC : i==1 ? VALUE_ALLOC : ARRAY_ADD;
            code=sql_result(0,7,1);
        } else {
            assert(!sql_result(i==5 ? 1 : 0,7,1));
            fail_result=ARRAY_ADD;
            code=sql_output(i==4);
        }
        fail_result=NO_FAILURE;
        assert(code==INTERNAL && !json_object_array_length(rows));
        Receipt keep={0};
        Json *r=finish_statement(&code,&keep);
        assert(code==INTERNAL && !row && !keep.owner && !get(r,"rows"));
        assert(is_text(get(r,"error"),"code","INTERNAL_ERROR"));
        json_object_put(r);
    }
}

static void first_row(void) {
    protocol=5;
    request=json_object_new_object();
    put(request,"id",str("first"));
    put(request,"sql",str("select count(*), sum(v) from t"));
    start_statement(string_field(request,"sql"),0,NULL);
    column("count","BIGINT");
    column("sum","BIGINT");
    reusable_view=1;
    field_count=2;
    primary=0;
    layout=1;
    assert(!sql_setup(0,2,0));
    sql_need(1);
    prepare_range_reply();
    assert(row && !json_object_array_length(rows) && full_row.bytes==7);
    view_state=VIEW_REJECTED;
    assert(!sql_reset_read() && !row && !range_reply && !full_row.bytes);
    assert(!json_object_array_length(rows) && !json_object_array_length(columns));
    column("count","BIGINT");
    column("sum","BIGINT");
    reusable_view=1;
    prepare_range_reply();
    Json *first=row;
    assert(first && !json_object_array_length(rows));
    sql_result(1,0,1);
    sql_result(1,0,0);
    assert(!sql_output(1) && !row && item(rows,0)==first);
    assert(!strcmp(json_object_to_json_string_ext(first,JSON_C_TO_STRING_PLAIN),"[\"0\",null]"));
    view_state=VIEW_REJECTED;
    assert(!sql_reset_read() && !row && !range_reply && !full_row.bytes);
    assert(!json_object_array_length(rows));
    release_statement();
}

static void prepared_arrays(void) {
    protocol=5;
    for (unsigned n=0;n<=33;n++) {
        request=json_object_new_object();
        put(request,"id",str("span"));
        put(request,"sql",str("select k from t where k>=0 and k<=31"));
        start_statement(string_field(request,"sql"),0,NULL);
        column("k","INTEGER");
        reusable_view=1;
        assert(!sql_setup(0,0,0));
        range_lo_at=26;
        row_key(lower,11);
        row_key(upper,11+n);
        prepare_range_reply();
        size_t reserved=n<32 ? n : 0;
        assert(row && range_count==reserved);
        for (unsigned i=0;i<3;i++) {
            assert(!sql_result(0,i,1) && !sql_output(0));
            assert(json_object_get_int(item(item(rows,i),0))==(int)i);
        }
        assert(range_count==(reserved>=2 ? reserved-2 : 0));
        view_state=VIEW_REJECTED;
        assert(!sql_reset_read() && !range_count && !range_lo_at && !row);
        release_statement();
    }
}

static void interrupted_row(void) {
    for (int i=0;i<3;++i) {
        assert(!request && !row && !range_reply);
        protocol=5;
        request=json_object_new_object();
        put(request,"id",str("partial"));
        start_statement("select k,v from t",0,NULL);
        column("k","INTEGER");
        column("v","INTEGER");
        reusable_view=1;
        prepare_range_reply();
        assert(row && range_reply);
        parked_view=has_snapshot=1;
        if (i==0) sql_result(0,7,1);
        if (i==2) {
            for (int k=1;k<=2;++k) {
                sql_result(0,k,1);
                sql_result(0,0,0);
                assert(!sql_output(0));
            }
        }
        uint64_t status=i==0 ? CANCELLED : 0;
        Receipt saved={0};
        Json *answer=finish_statement(&status,&saved);
        assert(!request && !row && !range_reply);
        if (!i) assert(status==CANCELLED && !saved.owner && !get(answer,"rows"));
        else {
            assert(!status && saved.owner==answer);
            const char *actual=json_object_to_json_string_ext(get(answer,"rows"),JSON_C_TO_STRING_PLAIN);
            assert(!strcmp(actual,i==1 ? "[]" : "[[1,null],[2,null]]"));
        }
        json_object_put(answer);
        assert(!reap());
    }
}

static void pending_and_scalar(void) {
    protocol=5;
    request=json_object_new_object();
    put(request,"id",str("test"));
    put(request,"sql",str("select sum(v) from t"));
    start_statement(string_field(request,"sql"),0,NULL);
    reusable_view=1;
    for (unsigned i=0;i<128;++i) {
        column("name","NUMERIC");
        sql_result(2,(uint64_t)INT64_MIN,100000);
    }
    encodings=0;
    assert(!sql_output(1) && !encodings && !result_bytes);
    assert(json_object_array_length(item(rows,0))==128);
    prepare_range_reply();
    assert(range_reply && !has_snapshot && !row);
    view_state=VIEW_REJECTED;
    assert(!sql_reset_read() && !range_reply && !has_snapshot);
    for (unsigned i=0;i<129;++i) sql_result(1,i,1);
    assert(!sql_output(1) && encodings==1 && result_bytes);
    release_statement();
}

static void edits_and_responses(void) {
    // Append, overlap, reverse order and a duplicate within one statement.
    clear_changes();
    assert(!record(7,"a",1,"0",1) && !sql_seal());
    assert(!stage(7,"c",1,"1",1) && !stage(7,"b",1,"2",1));
    assert(!sql_seal() && visible==3 && !batch);
    assert(changes[edits[1].at]=='b' && changes[edits[2].at]=='c');
    assert(!stage(7,"c",1,"3",1) && !sql_seal());
    assert(visible==3 && changes[edits[2].at+5]=='3');
    assert(!stage(7,"0",1,"4",1) && !sql_seal() && visible==4);
    assert(!stage(7,"d",1,"5",1) && !stage(7,"d",1,"6",1) && sql_seal()==DUP_KEY);
    assert(visible==4);
    clear_changes();
    protocol=5;
    tx=ACTIVE;
    db_token=9;
    base_seq=47;
    statement=BEGIN_K;
    for (int i=1;i<=2;i++) {
        drop_string=i;
        Json *g=generation(47);
        assert(!tx_generation && get(g,"token") && get(g,"seq"));
        json_object_put(g);
    }
    Json *pinned=generation(47);
    assert(pinned==tx_generation);
    statement=UPDATE_K;
    Json *same=generation(47),*other=generation(48);
    assert(same==pinned && other!=pinned && !strcmp(string_field(other,"seq"),"48"));
    json_object_put(same);
    json_object_put(other);
    db_token=10;
    other=generation(47);
    assert(other!=pinned && !strcmp(string_field(other,"token"),"10"));
    json_object_put(other);
    db_token=9;
    statement=COMMIT_K;
    other=generation(47);
    assert(other!=pinned);
    json_object_put(other);
    sql_reset();
    assert(!tx_generation && !strcmp(string_field(pinned,"seq"),"47"));
    json_object_put(pinned);
    tx=ACTIVE;
    statement=BEGIN_K;
    json_object_put(generation(48));
    fail_tx();
    assert(tx==FAILED && !tx_generation);
    sql_reset();

    projected=4;
    rows=json_object_new_array();
    projection[0]=0; projection[1]=1; projection[2]=2; projection[3]=3;
    fields[0]=(Field){.biased=0};
    fields[1]=(Field){.biased=UINT32_MAX};
    fields[2]=(Field){.null=1};
    fields[3]=(Field){.biased=2147483648ULL};
    const char *text="[-2147483648,2147483647,null,0]";
    result_bytes=MAX_FRAME-strlen(text)-1;
    assert(!sql_emit() && result_bytes==MAX_FRAME);
    assert(!strcmp(text,json_object_to_json_string_ext(item(rows,0),JSON_C_TO_STRING_PLAIN)));
    assert(sql_emit()==LIMIT && json_object_array_length(rows)==1);
    sql_begin();
    fail_result=ROW_ALLOC;
    assert(sql_emit()==INTERNAL && json_object_array_length(rows)==1);
    fail_result=NO_FAILURE;
    result_bytes=0;
    assert(!sql_emit() && json_object_array_length(rows)==2);
    assert(!strcmp(text,json_object_to_json_string_ext(item(rows,1),JSON_C_TO_STRING_PLAIN)));
    sql_reset();
    fail_result=VALUE_ALLOC;
    assert(sql_emit()==INTERNAL);
    fail_result=ARRAY_ADD;
    assert(sql_emit()==INTERNAL);
    fail_result=NO_FAILURE;
    json_object_put(rows);
    rows=NULL;
    projected=result_bytes=0;
}

// An ordinary edit must never enter the preview completion path.
int bk_branch_done(BranchEnd *end) { (void)end; abort(); }
static void pending_bytes(void) {
    pending_update();
    sql_begin();
    statement=BEGIN_K;
    json_object_put(generation(base_seq));
    assert(tx_generation && !tx_generation_bytes);
    for (int i=0;i<24;++i) {
        statement=(int[]){INSERT_K,DELETE_K,UPDATE_K}[i%3];
        struct PendingFrame f={0};
        projected=i%2;
        affected=(unsigned[]){0,1,10,INT32_MAX}[i/6];
        put(request,"id",str(i%2 ? "x\"\n\\/" : "日本語"));
        add(columns,str("id\"\n/"));
        add(rows,json_object_new_array());
        Json *original=success();
        Receipt check;
        assert(checked_frame(original,&check) && pending_edit(&f));
        uint32_t length;
        memcpy(&length,f.bytes,4);
        assert(f.size==4+check.length && ntohl(length)==check.length);
        assert(!memcmp(f.bytes+4,check.body,check.length));
        json_object_put(original);
    }
    struct PendingFrame f={0};
    used_index=7;
    assert(!pending_edit(&f));
    used_index=0;
    ++base_seq;
    assert(!pending_edit(&f));
    --base_seq;
    ++db_token;
    assert(!pending_edit(&f));
    --db_token;
    statement=COMMIT_K;
    assert(!pending_edit(&f));
    statement=UPDATE_K;
    // Include a null and a string requiring escaping in the nested
    // values. Count bytes after JSON encoding including both brackets.
    json_object_put(rows);
    rows=json_object_new_array();
    add(rows,NULL);
    add(rows,str("quoted\""));
    add(rows,str(""));
    affected=0;
    projected=1;
    assert(pending_edit(&f));
    size_t room=sizeof f.bytes-f.size;
    char fill[1025];
    memset(fill,'a',sizeof fill);
    assert(room>0 && room+1<=sizeof fill);
    for (int i=0;i<=1;i++) {
        assert(!json_object_array_put_idx(rows,2,json_object_new_string_len(fill,(int)room+i)));
        f.size=0;
        Json *original=success();
        Receipt encoded;
        assert(checked_frame(original,&encoded) && encoded.length==1024+(size_t)i);
        assert(pending_edit(&f)==!i);
        if (!i) assert(f.size==sizeof f.bytes && !memcmp(f.bytes+4,encoded.body,1024));
        else assert(!f.size);
        json_object_put(original);
    }
    for (int i=0;i<1024;i++) add(rows,json_object_new_int(i));
    assert(!pending_edit(&f) && !f.size);
    uint64_t code=0;
    Receipt result={0};
    Json *r=build_response(&code,&result,&f);
    assert(r && !code && !f.size && result.owner==r && result.length>1024);
    json_object_put(r);
    release_statement();
    sql_reset();
    assert(!tx_generation_bytes);
}

static void control_bytes(void) {
    assert(tx==IDLE && !request && !admitted.owner && !tx_generation);
    for (int mode=0;mode<6;++mode) {
        protocol=5;
        db_token=mode==0 ? 0 : ULLONG_MAX;
        base_seq=mode==0 ? ULLONG_MAX : mode;
        for (int rollback=0;rollback<=1;++rollback) {
            request=json_object_new_object();
            put(request,"id",str(mode%2 ? "\"\\/\n" : "世代"));
            start_statement(rollback ? "rollback" : "begin",0,NULL);
            if (rollback) sql_reset();
            else { has_snapshot=1; sql_begin(); }
            struct PendingFrame f={0};
            if (mode==2) used_index=1;
            if (mode==3) projected=1;
            if (mode==4) isolated=1;
            if (mode==5) has_snapshot=rollback;
            assert(pending_control(&f)==(mode<2));
            isolated=0;
            if (mode<2) {
                assert(rollback ? !tx_generation_bytes : !!tx_generation_bytes);
                Json *expected=success();
                Receipt original={0};
                assert(checked_frame(expected,&original));
                assert(f.size==4+original.length && number(f.bytes,4)==original.length);
                assert(!memcmp(f.bytes+4,original.body,original.length));
                json_object_put(expected);
            } else assert(!f.size);
            release_statement();
        }
    }
    has_snapshot=projected=used_index=0;
}

static void finish_edit(void) {
    int pair[2];
    assert(!socketpair(AF_UNIX,SOCK_STREAM,0,pair));
    channel=pair[0];
    for (int i=0;i<3;++i) {
        pending_update();
        if (!i) sql_begin();
        put(request,"id",str(i ? "next" : "first"));
        if (i==2) deadline=now_ms();
        sql_finish(0);
        assert(!request && !columns && !rows && !row && !admitted.owner);
        uint32_t size;
        char data[1025];
        assert(transfer(pair[1],&size,4,0) && ntohl(size)<=1024);
        assert(transfer(pair[1],data,ntohl(size),0));
        data[ntohl(size)]=0;
        Json *r=json_tokener_parse(data);
        assert(r && !strcmp(string_field(r,"id"),i ? "next" : "first"));
        if (i==2) assert(tx==FAILED && !get(r,"rows") &&
            !strcmp(string_field(get(r,"error"),"code"),"TRANSACTION_TIMEOUT"));
        else assert(tx==ACTIVE && !strcmp(string_field(r,"outcome"),"pending") &&
            json_object_get_int(item(item(get(r,"rows"),0),0))==42);
        json_object_put(r);
    }
    close(channel);
    close(pair[1]);
    channel=-1;
    sql_reset();
    assert(!reap());
}

int main(void) {
    edits_and_responses();
    Json *limits=generation_of(UINT64_MAX,0);
    assert(!strcmp(string_field(limits,"token"),"18446744073709551615"));
    assert(!strcmp(string_field(limits,"seq"),"0"));
    json_object_put(limits);
    result_failure();
    typed_rows();
    first_row();
    prepared_arrays();
    interrupted_row();
    pending_and_scalar();
    text_fields();
    select_reply(0,0,SIZE_MAX);
    select_reply(0,CANCELLED,SIZE_MAX);
    select_reply(512,0,SIZE_MAX);
    select_reply(513,0,SIZE_MAX);
    select_reply(512,0,515);
    select_reply(513,0,516);
    select_reply(MAX_FRAME,0,SIZE_MAX);
    select_reply(MAX_FRAME+1,0,SIZE_MAX);
    select_reply(0,0,2);
    select_reply(0,0,4);
    select_reply(0,0,11);
    receipt(UPDATE_K,0,SIZE_MAX);
    receipt(UPDATE_K,CONFLICT,SIZE_MAX);
    receipt(UPDATE_K,CANCELLED,SIZE_MAX);
    receipt(UPDATE_K,UNKNOWN,SIZE_MAX);
    receipt(COMMIT_K,UNKNOWN,SIZE_MAX);
    receipt(COMMIT_K,0,SIZE_MAX);
    receipt(CREATE_K,0,SIZE_MAX);
    receipt(UPDATE_K,0,2);
    receipt(UPDATE_K,0,4);
    receipt(UPDATE_K,0,11);
    size_limit(MAX_FRAME);
    size_limit(MAX_FRAME+1);
    receipt(UPDATE_K,0,SIZE_MAX);
    receipt(COMMIT_K,0,2);
    receipt(COMMIT_K,0,4);
    receipt(COMMIT_K,0,11);
    pending_bytes();
    control_bytes();
    finish_edit();
    return 0;
}
