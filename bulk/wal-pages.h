// A generation reserves increasing physical ranges, first from the holes
// in its starting root, then from the end of the file. Retired ranges enter
// the next generation only. The worker never reads the mutable free map.
typedef struct { U pos, length, offset; } Span;
typedef struct {
    int fd;
    unsigned char *bytes, *manifest;
    U base, length, log_bytes, limit, cut, manifest_bytes;
    Span *spans;
    U ranges, capacity;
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
    size += n;
    return size-n;
}

static U reserve_span(U n) {
    Generation *g = active;
    if (n > ARENA-g->length) exit(6);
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

// NWR3 groups upper levels into 64 KiB runs. Reserve the run in both
// address spaces at once, so the overlay remains sorted even as leaves
// and branches arrive interleaved. Never carry a reservation across txs.
static U branch_at, branch_offset, branch_used;
static void finish_branch(void) {
    if (!branch_used) return;
    if (branch_used<GROUP) {
        U tail = GROUP-branch_used;
        memset(active->bytes+branch_offset+branch_used,0,tail);
        remember(branch_at+branch_used,tail,size);
        slack += tail;
    }
    branch_used = 0;
}

static U wal_stage(const unsigned char *data, U n, U level) {
    U pos, offset;
    if (managed_wal && level && group_enabled && n<=GROUP) {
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
    }
    memcpy(active->bytes+offset,data,n);
    return pos;
}

static void seal_generation(Generation *g) {
    g->limit = size;
    g->cut = position();
    if (!managed_wal) return;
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
        if (!source) source = cover(frozen,pos,&part);
        if (source) memcpy(p,source,part);
        else fetch_file(p,pos,part);
        p += part;
        n -= part;
        pos += part;
    }
}

// Only the foreground thread accesses the index cache. Payloads and the
// full-scan path bypass it. The per-set replacement policy is LRU.
enum { WAYS=4, NODE=8192 };
typedef struct { U pos, length, age; } Tag;
static U sets, age, cache_budget;
static Tag *tags;
static unsigned char *cache;

static void configure_pages(void) {
    U mib = setting("NX_INDEX_MIB",64,512);
    sets = mib*CHUNK/(WAYS*(NODE+sizeof(Tag)));
    cache_budget = sets*WAYS*(NODE+sizeof(Tag));
    if (sets) {
        tags = calloc(sets*WAYS,sizeof(Tag));
        cache = malloc(sets*WAYS*NODE);
        if (!cache || !tags) exit(7);
    }
    chunk_bytes = setting("NX_WAL_CHUNK_KIB",512,ARENA/1024)*1024;
    if (!chunk_bytes) exit(2);
    rate = setting("NX_WAL_MIB_S",2048,65536)*CHUNK;
}

static Tag *bucket(U pos) {
    return tags+((pos*11400714819323198485ULL >> 32)%sets)*WAYS;
}

static void cache_forget(U pos) {
    if (!sets) return;
    Tag *set = bucket(pos);
    for (U i=0; i<WAYS; ++i)
        if (set[i].length && set[i].pos==pos) set[i].length = 0;
}

static void cache_read(unsigned char *out, U pos, U n) {
    if (!sets || n>NODE || mode==3) {
        wal_fetch(out,pos,n);
        ++times.bypass;
        return;
    }
    Tag *set = bucket(pos), *victim = set;
    for (U i=0; i<WAYS; ++i) {
        Tag *t = set+i;
        if (t->pos==pos && t->length==n) {
            memcpy(out,cache+(t-tags)*NODE,n);
            t->age = ++age;
            ++times.hits;
            return;
        }
        if (!t->length || (victim->length && t->age<victim->age)) victim = t;
    }
    ++times.misses;
    wal_fetch(out,pos,n);
    // A successful edit retires every visited node. Don't admit nodes
    // which will be unreachable as soon as this request completes.
    if (mode!=4) return;
    if (victim->length) ++times.evictions;
    *victim = (Tag){pos,n,++age};
    memcpy(cache+(victim-tags)*NODE,out,n);
}
