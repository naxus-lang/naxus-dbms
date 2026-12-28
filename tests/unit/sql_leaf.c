// Exercise the storage buffer in the same translation unit as the page cache.
#include <assert.h>
#include "src/platform/common/io.c"

static int enabled;
size_t sql_view_buffer(void) { return enabled ? 16384 : 0; }

static void prefix_and_crc(void) {
    unsigned char data[32800],buf[16384],copy[sizeof data];
    for (size_t i=0;i<sizeof data;++i) data[i]=(unsigned char)(i*73);
    for (unsigned n=1;n<=LEAF_BYTES;++n) {
        uint16_t from=n%128,to=n/33;
        uint32_t bounds=from|((uint32_t)to<<16);
        uint32_t crc=crc32(0,data+1,n);
        assert(leaf_run_crc(data+1,n,from,to)==crc32(crc,(const Bytef *)&bounds,4));
    }
    enabled=1;
    const size_t cuts[]={19,2047,2048,2049,16383,16384,16385,32767,32769,sizeof data};
    for (size_t i=0;i<sizeof cuts/sizeof *cuts;++i) {
        FILE *f=tmpfile();
        assert(f && !setvbuf(f,(char *)buf,_IOFBF,sizeof buf));
        range_prefix=0;
        first_range_block(f,data,cuts[i]);
        size_t expected=cuts[i]<2048 ? 0 : cuts[i]<16384 ? 2048 : (cuts[i]/16384)*16384;
        struct stat s;
        assert(!fstat(fileno(f),&s) && (size_t)s.st_size==expected);
        first_range_block(f,data+cuts[i],sizeof data-cuts[i]);
        assert(range_prefix==16384 && !fflush(f));
        rewind(f);
        assert(fread(copy,1,sizeof copy,f)==sizeof copy && !memcmp(copy,data,sizeof copy));
        assert(getc(f)==EOF && !fclose(f));
    }
    enabled=0;
}

static void value_pages(void) {
    unsigned char disk[NODE+103];
    for (size_t i=0;i<sizeof disk;++i) disk[i]=(unsigned char)(i*37);
    U at=259;
    uint32_t crc=value_crc(disk+at,11);
    for (int i=0;i<4;i++) disk[at+11+i]=(unsigned char)(crc>>(24-8*i));
    FILE *f=tmpfile();
    assert(f && fwrite(disk,1,sizeof disk,f)==sizeof disk && !fflush(f));
    store=fileno(f);
    size=sizeof disk;
    init_pool(pools+2,16*NODE,NODE);
    spread_view_pages=1;
    final_read=0;
    follow_interval=VIEW_CHAIN;
    next_read=0;
    assert(!sql_value_page(at,15,size) && !times.misses);
    assert(!sql_value_page(NODE,15,size) && !times.misses);
    assert(!sql_value_page(NODE-2,15,size));
    follow_interval=0;
    final_read=VIEW_CHAIN;
    assert(sql_value_page(at,15,size) && times.misses==1);
    assert(window==at && available==15 && !memcmp(sequential,disk+at,15));
    unsigned char temp[NODE];
    const unsigned char *borrow=temp;
    assert(cache_page(temp,0,NODE,1,&borrow) && borrow!=temp && !memcmp(borrow,disk,NODE));
    assert(times.hits==1);
    times.hits=0;
    memset(sequential,0x7f,NODE);
    assert(sql_value_page(at-1,12,size) && times.hits==1);
    assert(window==at-1 && available==12 && !memcmp(sequential,disk+at-1,12));
    assert(sequential[12]==0x7f);
    ++seq;
    assert(!sql_value_page(at,15,size));
    --seq;
    cache_forget(0);
    times.hits=times.misses=window=available=0;
    final_read=VIEW_LAST_RANGE;
    next_read=0;
    assert(!sql_value_page(at,15,size) && !times.misses);
    next_read=at;
    assert(sql_value_page(at,15,size) && times.misses==1 && !window && available==NODE);
    assert(!memcmp(sequential,disk,NODE));
    available=next_read=0;
    memset(sequential,0,NODE);
    assert(sql_value_page(83,15,size) && times.hits==1 && !memcmp(sequential,disk,NODE));
    assert(!sql_value_page(NODE-7,15,size) && !sql_value_page(0,NODE+1,size));
    next_read=NODE;
    assert(sql_value_page(NODE,103,size) && window==NODE && available==103);
    assert(!memcmp(sequential,disk+NODE,103));
    assert(!sql_value_page(NODE,104,size));
    assert(!sql_value_page(size+1,1,size) && !sql_value_page(0,0,size));
    seq++;
    assert(!sql_value_page(at,15,size));
    seq--;
    token++;
    assert(!sql_value_page(at,15,size));
    token--;
    final_read=VIEW_LAST_POINT;
    assert(!sql_value_page(at,15,size));
    final_read=0;
    follow_interval=VIEW_FOLLOW;
    next_read=0;
    assert(!sql_value_page(NODE-2,4,size));
    assert(!sql_value_page(at,15,size));
    assert(sql_value_page(at,4,size) && available==4 && !memcmp(sequential,disk+at,4));
    next_read=at+4;
    assert(!sql_value_page(at+4,4,size));
    next_read=0;
    ++seq;
    assert(!sql_value_page(at,4,size));
    --seq;
    follow_interval=0;
    final_read=VIEW_LAST_INDEX_ROW;
    assert(sql_value_page(at,15,size) && available==15 && !memcmp(sequential,disk+at,15));
    ++token;
    assert(!sql_value_page(at,15,size));
    --token;
    available=next_read=0;
    final_read=VIEW_LAST_RANGE;
    enabled=0;
    assert(!sql_value_page(at,15,size));
    enabled=1;
    active->length=1;
    assert(!sql_value_page(at,15,size));
    active->length=0;
    assert(bk_read_output(at,15,3)==1 && !memcmp(ptr(37,3,15),disk+at,15));
    Tag *set=bucket(pools+2,0), *hit=NULL;
    for (unsigned i=0;i<WAYS;i++)
        if (set[i].length==NODE && !set[i].pos) hit=set+i;
    assert(hit);
    unsigned char *page=pools[2].bytes+(hit-pools[2].tags)*NODE;
    final_read=0;
    follow_interval=VIEW_FOLLOW;
    memset(page+at+32,0,4); // CRC of the empty index value
    available=next_read=0;
    assert(bk_read_output(at+32,4,3));
    page[at+32]^=1;
    available=next_read=0;
    assert(!bk_read_output(at+32,4,3));
    follow_interval=0;
    page[at+5]^=1;
    final_read=VIEW_LAST_INDEX_ROW;
    available=next_read=0;
    assert(!bk_read_output(at,15,3));
    final_read=VIEW_LAST_RANGE;
    available=next_read=0;
    assert(!bk_read_output(at,15,3));
    final_read=VIEW_CHAIN;
    available=next_read=0;
    assert(!bk_read_output(at,15,3));
    final_read=0;
    follow_interval=VIEW_CHAIN;
    available=next_read=0;
    assert(!bk_read_output(at,15,3));
    follow_interval=0;
    assert(!fclose(f));
    free(pools[2].tags);
    free(pools[2].bytes);
}

int main(void) {
    prefix_and_crc();
    active=generations;
    token=21;
    seq=43;
    mode=4;
    wal_enabled=1;
    assert(!reserve_leaf_buffer(sizeof(LeafBuffer)));
    session=TX_VIEW;
    assert(!reserve_leaf_buffer(sizeof(LeafBuffer)));
    enabled=1;
    assert(!reserve_leaf_buffer(sizeof(LeafBuffer)-1));
    assert(reserve_leaf_buffer(sizeof(LeafBuffer))==sizeof(LeafBuffer));
    unsigned char *page=ptr(3,0,100),*body=ptr(37,0,LEAF_BYTES);
    page[99]=19;
    memset(body,23,LEAF_BYTES);
    bk_leaf_save(10000,100,0,0,0);
    bk_leaf_save(10000,100,0,0,LEAF_BYTES+1);
    assert(!leaf_buffer && !bk_leaf_find(10000,100,0));
    bk_leaf_save(10000,100,0,0,LEAF_BYTES);
    memset(body,0,LEAF_BYTES);
    U h=bk_leaf_find(10000,100,0);
    assert(h && !bk_leaf_find(10001,100,0) && !bk_leaf_find(10000,101,0));
    assert(!bk_leaf_load(0,10000,100,0) && !bk_leaf_load(LEAF_SLOTS+1,10000,100,0));
    assert(!bk_leaf_load(h,10000,101,0) && !bk_leaf_load(h,10001,100,0));
    page[99]^=1;
    assert(!bk_leaf_find(10000,100,0) && !bk_leaf_load(h,10000,100,0));
    page[99]^=1;
#define EXCLUDED(field,value) do { \
    field=(value); \
    assert(!bk_leaf_find(10000,100,0) && !bk_leaf_load(h,10000,100,0)); \
    bk_leaf_save(10000,100,0,0,1); \
    assert(leaf_buffer->hand==1); \
} while (0)
    EXCLUDED(seq,44); seq=43;
    EXCLUDED(token,20); token=21;
    EXCLUDED(mode,0); mode=4;
    EXCLUDED(session,0); session=TX_VIEW;
    EXCLUDED(wal_enabled,0); wal_enabled=1;
    EXCLUDED(enabled,0); enabled=1;
    EXCLUDED(recovering,1); recovering=0;
    EXCLUDED(active,NULL); active=generations;
    EXCLUDED(active->length,1); active->length=0;
    EXCLUDED(frozen,generations+1); frozen=NULL;
    EXCLUDED(queued,1); queued=0;
    EXCLUDED(branch_peer,1); branch_peer=-1;
#undef EXCLUDED
    leaf_buffer->body[h-1][13]^=1;
    assert(bk_leaf_find(10000,100,0)==h && bk_leaf_load(h,10000,100,0)==(U)-1);
    leaf_buffer->body[h-1][13]^=1;
    leaf_buffer->tag[h-1].length=LEAF_BYTES+1;
    assert(bk_leaf_load(h,10000,100,0)==(U)-1);
    leaf_buffer->tag[h-1].length=LEAF_BYTES;
    for (U i=0;i<LEAF_BYTES;++i) assert(body[i]==0);
    assert(bk_leaf_load(h,10000,100,0)==LEAF_BYTES);
    assert(leaf_buffer->hint==h%LEAF_SLOTS);
    leaf_buffer->hint=LEAF_SLOTS-1;
    assert(bk_leaf_find(10000,100,0)==h);
    for (U i=0;i<LEAF_BYTES;++i) assert(body[i]==23);
    for (U i=0;i<LEAF_SLOTS;++i) bk_leaf_save(11000+i*100,100,0,0,i+1);
    assert(!bk_leaf_find(10000,100,0) && !bk_leaf_load(h,10000,100,0));
    assert(bk_leaf_load(h,11000+(LEAF_SLOTS-1)*100,100,0)==LEAF_SLOTS);
    // Two ranges on the same leaf may start at different slots.
    U hand=leaf_buffer->hand;
    bk_leaf_save(9000,100,(U)UINT32_MAX+1,0,4);
    assert(leaf_buffer->hand==hand);
    memset(body,51,4);
    bk_leaf_save(9000,100,3,0,4);
    memset(body,52,2);
    bk_leaf_save(9000,100,4,0,2);
    memset(body,0,4);
    U a=bk_leaf_find(9000,100,3),b=bk_leaf_find(9000,100,4);
    assert(a && b && a!=b);
    assert(!bk_leaf_find(9000,100,0) && !bk_leaf_find(9000,100,5));
    assert(!bk_leaf_load(a,9000,100,4) && !bk_leaf_load(b,9000,100,3));
    leaf_buffer->tag[a-1].begin^=1;
    assert(bk_leaf_find(9000,100,2)==a);
    assert(bk_leaf_load(a,9000,100,2)==(U)-1 && body[0]==0);
    leaf_buffer->tag[a-1].begin^=1;
    assert(body[0]==0 && bk_leaf_load(a,9000,100,3)==4 && body[3]==51);
    leaf_buffer->body[a-1][0]^=1;
    assert(!bk_leaf_load(a,9000,100,4));
    assert(bk_leaf_load(a,9000,100,3)==(U)-1);
    assert(bk_leaf_load(b,9000,100,4)==2 && body[0]==52);
    // An end slot in the handle is not sufficient: the CRC also covers
    // the slot recorded beside the bytes, even after a fresh lookup.
    hand=leaf_buffer->hand;
    bk_leaf_save(9200,100,1,3,4);
    bk_leaf_save(9200,100,0,128,4);
    bk_leaf_save(9200,100,128,0,4);
    assert(leaf_buffer->hand==hand && !bk_leaf_find(9200,100,0));
    memset(body,53,4);
    bk_leaf_save(9200,100,0,3,4);
    U c=bk_leaf_find(9200,100,0);
    assert((c>>32)==3 && !bk_leaf_find(9200,100,1));
    memset(body,0,4);
    assert(!bk_leaf_load((uint32_t)c,9200,100,0));
    LeafTag *tag=&leaf_buffer->tag[(uint32_t)c-1];
    tag->stop^=1;
    assert(!bk_leaf_load(c,9200,100,0));
    assert(bk_leaf_load(bk_leaf_find(9200,100,0),9200,100,0)==(U)-1 && !body[0]);
    tag->stop^=1;
    assert(bk_leaf_load(c,9200,100,0)==4 && body[0]==53);
    bk_leaf_save(9200,100,0,0,4);
    assert(leaf_buffer->hand==hand+1 && !bk_leaf_load(c,9200,100,0));
    assert(bk_leaf_load(bk_leaf_find(9200,100,0),9200,100,0)==4);
    value_pages();
    free(leaf_buffer);
    return 0;
}
