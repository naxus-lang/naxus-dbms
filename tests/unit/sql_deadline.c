// Use independent artificial epochs. A read must never compare one clock
// with an expiry expressed in units of the other.
#include <assert.h>
#include <stdint.h>
#include <time.h>
#include <mach/mach_time.h>

static uint64_t ticks,ms;
static unsigned reads,conversions,other;
static int unavailable;
static uint64_t continuous_probe(void) { ++reads; return ticks; }
static uint64_t ns_probe(clockid_t id) {
    assert(id==CLOCK_MONOTONIC);
    ++other;
    return ms*1000000+999999;
}
static kern_return_t base_probe(mach_timebase_info_t info) {
    ++conversions;
    if (unavailable) return KERN_FAILURE;
    info->numer=125;
    info->denom=3;
    return KERN_SUCCESS;
}
#define mach_continuous_time continuous_probe
#define mach_timebase_info base_probe
#define clock_gettime_nsec_np ns_probe
#include "src/sql/session.c"
#undef clock_gettime_nsec_np
#undef mach_timebase_info
#undef mach_continuous_time

static void begin_query(const char *sql) {
    request=json_object_new_object();
    put(request,"sql",str(sql));
    start_statement(sql,0,NULL);
}
static void scales(void) {
    assert(!read_cutoff(0,1,1,300000));
    assert(!read_cutoff(1,0,1,300000));
    assert(!read_cutoff(1,1,0,300000));
    assert(!read_cutoff(UINT64_MAX-1,1,1,300000));
    assert(read_cutoff(1999999,1,1,300000)==300001000000ULL);
    assert(read_cutoff(2000000,1,1,300000)==300002000000ULL);
    assert(read_cutoff(47999,125,3,300000)==300001ULL*24000);
    assert(read_cutoff(48000,125,3,300000)==300002ULL*24000);
    // Round up a fractional tick at the millisecond boundary.
    assert(read_cutoff(1,7,1,1)==142858);
    assert(read_cutoff(1ULL<<61,125,3,300000)==
           (((1ULL<<61)/24000+300000)*24000));
}
static void expires_before_row(void) {
    ticks=47999;
    begin_query("select k from items");
    uint64_t until=300001ULL*24000;
    assert(query_deadline.ticks==until && !query_deadline.ms);
    assert(reads==1 && conversions==1 && !other);
    field_count=1;
    primary=0;
    layout=table_id=1;
    fields[0]=(Field){.id=1,.flags=2};
    unsigned char k[9],v[]={1,1,0},buffer[64];
    row_key(k,7);
    memcpy(lower,k,9);
    memcpy(upper,k,9);
    size_t n=tuple(buffer,k,9,v,sizeof v)-sizeof header-2;
    memcpy(range_input,buffer+sizeof header,n);
    memcpy(range_input+n,buffer+sizeof header,n);
    range_input[2*n-3]=99;
    range_at=0;
    range_end=2*n;
    pending=-1;
    ticks=until-1;
    assert(sql_row()==1 && range_at==n && reads==2 && !other);
    ticks=until;
    assert(sql_row()==TX_TIMEOUT && range_at==n && reads==3);
    assert(sql_poll_query()==TX_TIMEOUT && reads==4);
    ticks+=60000000;
    assert(sql_row()==TX_TIMEOUT && range_at==n && reads==5 && !other);
    release_statement();
    assert(!query_deadline.ticks && !query_deadline.ms);
    // Before the next deadline the same damaged row must be diagnosed.
    begin_query("select k from items");
    field_count=1;
    assert(sql_row()==INTERNAL && range_at==2*n);
    release_statement();
}
static void rebinding(void) {
    begin_query("select k from items");
    uint64_t until=query_deadline.ticks;
    ticks=until-1;
    unavailable=1;
    view_state=VIEW_REJECTED;
    assert(!sql_reset_read() && query_deadline.ticks==until);
    assert(!query_deadline.ms);
    ticks=until;
    view_state=VIEW_REJECTED;
    assert(sql_reset_read()==TX_TIMEOUT && query_deadline.ticks==until);
    release_statement();
    begin_query("select k from items");
    until=query_deadline.ms;
    assert(until==ms+300000 && !query_deadline.ticks);
    unavailable=0;
    ms=until-1;
    view_state=VIEW_REJECTED;
    assert(!sql_reset_read() && query_deadline.ms==until && !query_deadline.ticks);
    release_statement();
}
static void buffered_deadline(void) {
    begin_query("select count(*) from items");
    field_count=layout=table_id=1;
    primary=0;
    row_key(lower,0);
    row_key(upper,UINT32_MAX);
    unsigned char k[9],v[]={1,1,0},buffer[64];
    row_key(k,7);
    size_t n=tuple(buffer,k,9,v,sizeof v)-sizeof header-2;
    memcpy(range_input,buffer+sizeof header,n);
    memcpy(range_input+n,buffer+sizeof header,n);
    pending=-1;
    cursor=stop=range_at=0;
    range_end=2*n;
    assert(!sql_setup(0,0,0));
    sql_need(0);
    ticks=query_deadline.ticks-1;
    unsigned before=reads;
    assert(sql_scan_cells()==1 && range_at==n && full_row.stride==n && reads==before+1);
    ++ticks;
    assert(sql_scan_cells()==TX_TIMEOUT && range_at==n && reads==before+2);
    --ticks;
    assert(sql_scan_cells()==1 && range_at==2*n && reads==before+3 && sql_cell(0)==7);
    range_at=0;
    assert(sql_scan_value(0)==7 && range_at==n && reads==before+4);
    ++ticks;
    assert(sql_scan_value(0)==SQL_NULL+1+TX_TIMEOUT && range_at==n && reads==before+5);
    --ticks;
    assert(sql_scan_value(0)==7 && range_at==2*n && reads==before+6);
    // The scalar fast path must yield to preview and transaction limits.
    range_at=0;
    unsigned old=other;
    preview_deadline=ms;
    assert(ms && sql_scan_value(0)==SQL_NULL+1+TX_TIMEOUT && range_at==0);
    assert(reads==before+6 && other==old+1);
    preview_deadline=0;
    tx=ACTIVE;
    deadline=ms;
    assert(sql_scan_value(0)==SQL_NULL+1+TX_TIMEOUT && !range_at);
    assert(reads==before+6 && other==old+2);
    tx=IDLE;
    query_deadline=(QueryDeadline){.ms=ms+1};
    assert(sql_scan_value(0)==7 && range_at==n && other==old+3);
    ++ms;
    assert(sql_scan_value(0)==SQL_NULL+1+TX_TIMEOUT && range_at==n && other==old+4);
    release_statement();
}

static void final_check(void) {
    preview_deadline=ms+20;
    begin_query("select 1");
    assert(query_deadline.ms==ms+300000 && !query_deadline.ticks);
    ms+=20;
    assert(expired());
    release_statement();
    preview_deadline=0;
    begin_query("select 1");
    put(request,"id",str("a"));
    ticks=query_deadline.ticks-1;
    assert(!expired());
    add(rows,json_object_new_array());
    ++ticks;
    uint64_t code=0;
    Receipt receipt={0};
    Json *result=finish_statement(&code,&receipt);
    assert(code==TX_TIMEOUT && !receipt.body);
    assert(!strcmp(string_field(get(result,"error"),"code"),"TRANSACTION_TIMEOUT"));
    assert(!get(result,"rows") && !get(result,"columns"));
    assert(!query_deadline.ms && !query_deadline.ticks);
    json_object_put(result);
}
int main(void) {
    scales();
    protocol=5;
    ms=12345;
    expires_before_row();
    rebinding();
    buffered_deadline();
    final_check();
    uint64_t before=reads;
    for (int i=0;i<3;++i) {
        isolated=i==0;
        unavailable=i==1;
        begin_query(i==2 ? "explain select 1" : "select 1");
        assert(!query_deadline.ticks && query_deadline.ms==ms+300000 && !expired());
        ms+=300000;
        assert(expired());
        release_statement();
    }
    tx=ACTIVE;
    deadline=ms+1;
    begin_query("select 1");
    assert(!query_deadline.ticks && !query_deadline.ms && !expired());
    ++ms;
    assert(expired());
    release_statement();
    tx=IDLE;
    sql_writer_deadline(ms);
    assert(expired() && reads==before);
    return 0;
}
