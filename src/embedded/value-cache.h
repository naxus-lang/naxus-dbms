// Only the current committed snapshot of one locked handle can populate
// these pages. Every payload, including a hit, still goes through bk_read's CRC.
enum { VALUE_WAYS=4, VALUE_SETS=4, TEMP_SETS=2 };
struct ValueCache {
    U clock;
    Tag tags[VALUE_SETS][VALUE_WAYS];
    unsigned char (*data)[VALUE_BLOCK];
};

static void invalidate_values(Resident *r) {
    if (r->values) memset(r->values->tags,0,sizeof r->values->tags);
}

static void range_value(unsigned char *out,U pos,U n) {
    Resident *r=call.db;
    // A cold reload can drop the cache between request setup and the read.
    // Memory blocks are already directly addressable.
    if ((!r->values && call.value_mode==VALUE_REUSE) || (r->image && r->image->fd<0)) {
        wal_fetch(out,pos,n);
        return;
    }
    U sets=r->image ? TEMP_SETS : VALUE_SETS;
    ValueCache *c=r->values;
    if (!c) {
        // Keep the page allocation block-aligned in size. It is optional
        // and only bytes covered by a completed fill can be accessed.
        c=calloc(1,sizeof *c);
        if (c) c->data=malloc(sets*VALUE_WAYS*VALUE_BLOCK);
        if (!c || !c->data) {
            free(c);
            wal_fetch(out,pos,n);
            return;
        }
        r->values=c;
    }
    while (n) {
        U page=pos/VALUE_BLOCK, base=page*VALUE_BLOCK;
        U set=page%sets, way=0;
        Tag *tags=c->tags[set];
        for (U i=0;i<VALUE_WAYS;i++) {
            if (tags[i].length && tags[i].pos==base) { way=i; break; }
            if (!tags[i].length || (tags[way].length && tags[i].age<tags[way].age)) way=i;
        }
        Tag *tag=tags+way;
        unsigned char *data=c->data[set*VALUE_WAYS+way];
        if (!tag->length || tag->pos!=base) {
            if (call.value_mode==VALUE_REUSE) { wal_fetch(out,pos,n); return; }
            // Consecutive misses more than one page apart suggest scattered
            // values. Fetch just this payload until locality returns. Store
            // page+1 so that zero means no previous miss in this request.
            U prior=call.last_miss;
            call.last_miss=page+1;
            if (prior && (page>prior || page+2<prior)) {
                KV_STOP("value-direct");
                wal_fetch(out,pos,n);
                return;
            }
            // Do not read adjacent disk bytes for a value already in a WAL arena.
            U part=n;
            const unsigned char *src=cover(active,pos,&part);
            if (!src) src=cover(frozen,pos,&part);
            if (src && part==n) { memcpy(out,src,n); return; }
            U width=committed-base;
            if (width>VALUE_BLOCK) width=VALUE_BLOCK;
            tag->length=0; // a failed fill may have overwritten the old bytes
            wal_fetch(data,base,width);
            *tag=(Tag){base,width,0};
            KV_STOP("value-fill");
        } else {
            call.last_miss=0;
            KV_STOP("value-hit");
        }
        tag->age=++c->clock;
        U offset=pos-base;
        if (offset>=tag->length) fail(2);
        U part=tag->length-offset;
        if (part>n) part=n;
        memcpy(out,data+offset,part);
        out+=part;
        pos+=part;
        n-=part;
    }
}
