// FIFO buffers for complete COPY tuples. Bound the total result before output.
typedef struct { unsigned char *data; U used, cap; } ArticleBuffer;
static ArticleBuffer article_rows[97];
static U article_bytes, article_start, article_exec, article_range, article_forced;
void bk_article_enable(void) { article_input = 1; }
U bk_article_active(void) { return article_input && !recovering; }
void bk_article_timer(void) { article_start = wal_clock(); }
void bk_article_plan(U width, U forced) {
    U stop = wal_clock();
    article_range = width;
    article_selective = article_index && (width ||
        (!forced && (bk_get(0,1,1)!=2 || bk_get(0,2,1)!=0)));
    article_forced = forced;
    article_exec = stop;
}
void bk_article_save(U score, U id, U n) {
    if (score>96 || n>518) exit(2);
    ArticleBuffer *b = &article_rows[score];
    article_bytes += 14+n;
    if (article_bytes>64*CHUNK) exit(6);
    if (b->used+14+n>b->cap) {
        b->cap = b->cap ? 2*b->cap : 1024;
        b->data = realloc(b->data,b->cap);
        if (!b->data) exit(7);
    }
    unsigned char *p = b->data+b->used;
    pack(p,2,2);
    pack(p+2,4,4);
    pack(p+6,4,id);
    pack(p+10,4,n);
    memcpy(p+14,ptr(36,0,n),n);
    b->used += 14+n;
}
void bk_article_flush(U score) {
    if (score>96) exit(2);
    ArticleBuffer *b = &article_rows[score];
    if (channel>=0 && b->used) collect_reply(b->data,b->used);
    else if (b->used && fwrite(b->data,1,b->used,stdout)!=b->used) exit(7);
    b->used = 0;
}
void bk_article_done(U visited, U bodies) {
    U stop = wal_clock();
    fprintf(stderr,"{\"plan\":\"%s\",\"reason\":\"%s\",\"visited\":%llu,\"bodies\":%llu,\"plan_ns\":%llu,\"exec_ns\":%llu}\n",
            article_range==5?"public":article_range?"range":"scan",
            article_range==5?"published":article_forced?"forced":article_range?"bounded":"full-domain",
            visited,bodies,article_exec-article_start,stop-article_exec);
    article_bytes = 0;
}
