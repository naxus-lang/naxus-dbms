// A generation reserves increasing physical ranges, first from the holes
// in its starting root, then from the end of the file. Retired ranges enter
// the next generation only. The worker never reads the mutable free map.
typedef struct { U pos, length, offset; } Span;
typedef struct {
    int fd;
    unsigned char *bytes, *manifest;
    U base, length, log_bytes, limit, cut, manifest_bytes;
    Span *spans;
    U ranges, capacity, prepare_insert;
#ifdef NX_SQL
    int insert_only;
#endif
} Generation;
static Generation generations[2], *active, *frozen;
static U seq, physical_start, staged_start, reused_start, retired_start;
static U chunk_bytes, rate, allocation_crc;

static U setting(const char *name, U fallback, U max) {
    const char *s = getenv(name);
    if (!s) return fallback;
    if (!*s) exit(2);
    U n = 0;
    for (; *s; ++s) {
        if (*s<'0' || *s>'9') exit(2);
        n = n*10+(*s-'0');
        if (n>max) exit(2);
    }
    return n;
}

static U position(void) { return managed_wal ? seq : size; }

static U place(U n) {
    while (cursor < original) {
        struct extent *e = holes+cursor;
        // Continue a run into its small tail. Avoid starting a batch
        // with thousands of tiny random writes to isolated holes.
        Span *last = active->ranges ? active->spans+active->ranges-1 : NULL;
        int adjacent = last && last->pos+last->length==e->pos;
        if (e->len<n || (!adjacent && e->len<minimum)) {
            ++cursor;
            continue;
        }
        U pos = e->pos;
        e->pos += n;
        e->len -= n;
        reclaimed += n;
        free_bytes -= n;
        return pos;
    }
    if (size > INT64_MAX-FOOT-n) exit(6);
#ifdef NX_SQL
    if (branch_peer>=0 && size+n-branch_limit>branch_budget) exit(6);
#endif
    size += n;
    return size-n;
}

static U reserve_span(U n) {
    Generation *g = active;
    if (n > arena_limit-g->length) exit(6);
#ifdef NX_EMBEDDED
    resident_reserve(g->length+n);
#endif
    U pos = place(n);
    Span *last = g->ranges ? &g->spans[g->ranges-1] : NULL;
    if (last && last->pos+last->length > pos) exit(2);
    if (last && last->pos+last->length == pos) last->length += n;
    else {
        if (g->ranges == g->capacity) {
            g->capacity = g->capacity ? g->capacity*2 : 64;
            Span *next = realloc(g->spans,g->capacity*sizeof(Span));
            if (!next) exit(7);
            g->spans = next;
        }
        g->spans[g->ranges++] = (Span){pos,n,g->length};
    }
    g->length += n;
    return pos;
}

#ifdef NX_SQL
// The live reader slot may already contain the prefix from the previous
// commit. Track writes into that prefix, including recycled page slots.
// Overflow disables the optimization for this transaction only.
enum { SQL_OVERWRITES=16 };
static struct { U offset, length; } sql_overwrites[SQL_OVERWRITES];
static unsigned sql_overwrites_used;
static void note_sql_write(U offset,U length);
#endif

// NWR3 groups upper levels into 64 KiB runs. Reserve the run in both
// address spaces at once, so the overlay remains sorted even as leaves
// and branches arrive interleaved. Never carry a reservation across txs.
static U branch_at, branch_offset, branch_used;
static void finish_branch(void) {
    if (!branch_used) return;
    if (branch_used<GROUP) {
        U tail = GROUP-branch_used;
#ifdef NX_SQL
        note_sql_write(branch_offset+branch_used,tail);
#endif
        memset(active->bytes+branch_offset+branch_used,0,tail);
        remember(branch_at+branch_used,tail,size);
        slack += tail;
    }
    branch_used = 0;
}

// NWR4 may overwrite obsolete nodes in the *active* arena only. A slot
// enters its size bin after the whole transaction has finished. Index the
// free list by number, never by pointer (remember() may grow the array).
typedef struct { size_t entry; U offset; unsigned next; } Slot;
enum { UNIT=256, MAX_NODE=16384, BINS=MAX_NODE/UNIT+1 };
static Slot *slots;
static unsigned bins[BINS], used_slots, slot_capacity;
static U folded, generation_folded;
static size_t first_retire;
#if defined(NX_EMBEDDED) || defined(NX_SQL)
static U group_start;
#endif
#ifdef NX_SQL
static void note_sql_write(U offset,U length) {
    if (offset>=group_start || sql_overwrites_used>SQL_OVERWRITES) return;
    if (length>group_start-offset) {
        sql_overwrites_used=SQL_OVERWRITES+1;
        return;
    }
    // Publication copies the final bytes, not the sequence of edits.
    // Coalesce adjacent or overlapping writes, never bridge a gap.
    if (sql_overwrites_used) {
        unsigned i=sql_overwrites_used-1;
        U start=sql_overwrites[i].offset, end=start+sql_overwrites[i].length;
        if (offset<=end && start<=offset+length) {
            if (offset<start) start=offset;
            if (offset+length>end) end=offset+length;
            sql_overwrites[i].offset=start;
            sql_overwrites[i].length=end-start;
            return;
        }
    }
    if (sql_overwrites_used<SQL_OVERWRITES) {
        sql_overwrites[sql_overwrites_used].offset=offset;
        sql_overwrites[sql_overwrites_used].length=length;
    }
    ++sql_overwrites_used;
}
#endif
static const unsigned char *cover(const Generation *g, U pos, U *n);

static void collect_retired(void) {
    for (size_t i=first_retire; i<count; ++i) {
        struct extent e = holes[i];
        if (!e.len || e.len>MAX_NODE || e.len%UNIT) continue;
        U part = e.len;
        const unsigned char *p = cover(active,e.pos,&part);
        if (!p || part!=e.len) continue;
#if defined(NX_EMBEDDED) || defined(NX_SQL)
        // Even a retirement in this group may refer to a page still
        // reachable from the committed root if the group is cancelled.
        if ((U)(p-active->bytes)<group_start) continue;
#endif
        if (used_slots==slot_capacity) {
            slot_capacity = slot_capacity ? slot_capacity*2 : 128;
            Slot *more = realloc(slots,slot_capacity*sizeof(Slot));
            if (!more) exit(7);
            slots = more;
        }
        unsigned k = e.len/UNIT;
        slots[used_slots] = (Slot){i,(U)(p-active->bytes),bins[k]};
        bins[k] = ++used_slots;
    }
    generation_folded += folded;
}

static U wal_stage(const unsigned char *data, U n, U level) {
    U pos, offset;
    int recycled = compact_wal && n<=MAX_NODE && !(n%UNIT) && bins[n/UNIT];
    if (recycled) {
        Slot slot = slots[bins[n/UNIT]-1];
        bins[n/UNIT] = slot.next;
        struct extent *e = holes+slot.entry;
        if (e->len!=n || slot.offset+n>staged_start) exit(2);
        pos = e->pos;
        offset = slot.offset;
        e->len = 0;
        free_bytes -= n;
        folded += n;
    } else if (managed_wal && level && group_enabled && n<=GROUP) {
        if (branch_used+n>GROUP) finish_branch();
        if (!branch_used) {
            branch_offset = active->length;
            branch_at = reserve_span(GROUP);
        }
        pos = branch_at+branch_used;
        offset = branch_offset+branch_used;
        branch_used += n;
    } else {
        offset = active->length;
        pos = reserve_span(n);
    }
    if (managed_wal) {
        unsigned char key[16];
        pack(key,8,pos);
        pack(key+8,8,n);
        allocation_crc = crc32(allocation_crc,key,sizeof key);
        // New bytes are covered by wal_end; reused slots precede its slice.
        if (recycled) allocation_crc = crc32(allocation_crc,data,(uInt)n);
    }
#ifdef NX_EMBEDDED
    if (call.preview && offset<group_start) {
        preview_write(offset,data,n);
        return pos;
    }
#endif
#ifdef NX_SQL
    note_sql_write(offset,n);
#endif
    memcpy(active->bytes+offset,data,n);
    return pos;
}

static void seal_generation(Generation *g) {
    g->limit = size;
    g->cut = position();
    if (!managed_wal) return;
    memset(bins,0,sizeof bins);
    used_slots = generation_folded = 0;
#if defined(NX_EMBEDDED) || defined(NX_SQL)
    // Slot indices are dead now. Keep the sorted prefix intact and omit
    // consumed retirements before sorting, just as the encoder skips them.
    size_t live=original;
    for (size_t i=original;i<count;i++)
        if (holes[i].len) holes[live++]=holes[i];
    count=live;
#endif
    g->manifest = encode_extents(seq,&g->manifest_bytes);
    // Restore exactly the canonical ordering that a restart would read.
    count = original = cursor = free_bytes = 0;
    for (U at=PREFIX+8; at<g->manifest_bytes; at+=ENTRY) {
        const unsigned char *p = g->manifest+at;
        remember(unpack(p,8),unpack(p+8,8),size);
    }
    original = count;
}

static void release_generation(Generation *g) {
#ifdef NX_SQL
    g->insert_only=0;
#endif
    free(g->manifest);
    g->manifest = NULL;
    g->manifest_bytes = g->ranges = g->length = g->log_bytes = 0;
}

static void fetch_file(unsigned char *data, U offset, U bytes);

// Return the source at pos, narrowing n at the next boundary even when
// there is a gap. This also handles a 1 MiB payload prefetch across runs.
static const unsigned char *cover(const Generation *g, U pos, U *n) {
    if (!g || !g->ranges) return NULL;
    U lo = 0, hi = g->ranges;
    while (lo<hi) {
        U mid = lo+(hi-lo)/2;
        Span r = g->spans[mid];
        if (r.pos+r.length <= pos) lo = mid+1;
        else hi = mid;
    }
    if (lo==g->ranges) return NULL;
    Span r = g->spans[lo];
    if (pos<r.pos) {
        if (*n>r.pos-pos) *n = r.pos-pos;
        return NULL;
    }
    if (*n>r.pos+r.length-pos) *n = r.pos+r.length-pos;
    return g->bytes+r.offset+(pos-r.pos);
}

static void wal_fetch(unsigned char *p, U pos, U n) {
    while (n) {
        U part = n;
        const unsigned char *source = cover(active,pos,&part);
#ifdef NX_EMBEDDED
        if (source && call.preview && group_start)
            source=preview_read(source,&part);
#endif
        if (!source) source = cover(frozen,pos,&part);
        if (source) memcpy(p,source,part);
        else fetch_file(p,pos,part);
        p += part;
        n -= part;
        pos += part;
    }
}

// Keep small leaves and larger upper levels in separate sets. Transient
// generations already have an in-memory copy and do not enter this cache.
enum { WAYS=4, NODE=8192 };
typedef struct { U pos, length, age; } Tag;
typedef struct { U sets, width; Tag *tags; unsigned char *bytes; } Pool;
static Pool pools[3];
static U age, cache_budget;
static int serial_write, parallel_points;

static void init_pool(Pool *c, U budget, U width) {
    c->sets = budget/(WAYS*(width+sizeof(Tag)));
    c->width = width;
    cache_budget += c->sets*WAYS*(width+sizeof(Tag));
    if (c->sets) {
        c->tags = calloc(c->sets*WAYS,sizeof(Tag));
        c->bytes = malloc(c->sets*WAYS*width);
        if (!c->bytes || !c->tags) exit(7);
    }
}
#ifdef NX_SQL
static U reserve_leaf_buffer(U budget);
static int spread_view_pages;
#endif
static void configure_pages(void) {
    U budget = setting("NX_INDEX_MIB",64,512)*CHUNK;
#ifdef NX_SQL
    U reserved=reserve_leaf_buffer(budget);
    cache_budget+=reserved;
    spread_view_pages=reserved!=0;
    budget-=reserved;
#endif
    if (compact_wal) {
        init_pool(pools,budget*3/4,2048);
        init_pool(pools+1,budget*3/16,4096);
        init_pool(pools+2,budget/16,NODE);
    } else init_pool(pools+2,budget,NODE);
    serial_write = setting("NX_WAL_SERIAL",0,1);
    parallel_points = compact_wal && setting("NX_POINT_PARALLEL",1,1);
    chunk_bytes = setting("NX_WAL_CHUNK_KIB",512,ARENA/1024)*1024;
    if (!chunk_bytes) exit(2);
    rate = setting("NX_WAL_MIB_S",2048,65536)*CHUNK;
}

static Tag *bucket(Pool *c, U pos) {
#ifdef NX_SQL
    // Mix page numbers into the low bits of aligned positions. Choose
    // this mapping once for the lifetime of a read-only worker's pools.
    if (spread_view_pages) pos^=pos>>12;
#endif
    return c->tags+((pos*11400714819323198485ULL >> 32)%c->sets)*WAYS;
}

static void cache_forget(U pos) {
    for (Pool *c=pools; c<pools+3; ++c) {
        if (!c->sets) continue;
        Tag *set = bucket(c,pos);
        for (U i=0; i<WAYS; ++i)
            if (set[i].length && set[i].pos==pos) set[i].length = 0;
    }
}

// A probe must not turn a single uncached value into a full page read.
// A point may borrow the page only until the next access to the pool.
// On bypass it still uses the caller's original buffer.
static int cache_page(unsigned char *out, U pos, U n, int probe, const unsigned char **hit) {
    Pool *c = pools+(!compact_wal || n>4096 ? 2 : n>2048 ? 1 : 0);
    if (!c->sets || n>NODE || mode==3) {
        if (probe) return 0;
        wal_fetch(out,pos,n);
        ++times.bypass;
        return 1;
    }
    Tag *set = bucket(c,pos), *victim = set;
    for (U i=0; i<WAYS; ++i) {
        Tag *t = set+i;
        if (t->pos==pos && t->length==n) {
            const unsigned char *p=c->bytes+(t-c->tags)*c->width;
            if (hit) *hit=p;
            else memcpy(out,p,n);
            t->age = ++age;
#ifdef NX_EMBEDDED_STOP
            KV_STOP("resident-hit");
#endif
            ++times.hits;
            return 1;
        }
        if (!t->length || (victim->length && t->age<victim->age)) victim = t;
    }
    if (probe) return 0;
    if (compact_wal && mode==4 && (active->length || frozen)) {
        U len = n;
        const unsigned char *p = cover(active,pos,&len);
        if (!p) p = cover(frozen,pos,&len);
        if (p && len==n) {
            memcpy(out,p,n);
            ++times.bypass;
            return 1;
        }
    }
    ++times.misses;
    unsigned char *page=c->bytes+(victim-c->tags)*c->width;
    if (hit && mode==4) {
        // The immutable worker has a single consumer. Publish the tag
        // only after the whole page is present.
        wal_fetch(page,pos,n);
        *hit=page;
    } else {
        wal_fetch(out,pos,n);
        if (mode!=4 && !(mode==5 && article_selective)) return 1;
        memcpy(page,out,n);
    }
    if (victim->length) ++times.evictions;
    *victim = (Tag){pos,n,++age};
    return 1;
}
static void cache_read(unsigned char *out, U pos, U n) {
    (void)cache_page(out,pos,n,0,NULL);
}
