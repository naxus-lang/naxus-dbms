// One manifest references immutable 4 KiB pages. A second set of slots leaves
// enough room to replace every live page without overwriting a published one.
typedef struct { uint32_t slot, check; } Ref;
typedef struct {
    Image head;
    Ref refs[];
} Manifest;
typedef struct {
    Manifest *next;
    Page **frozen;
    Page *index;
    U cut, begin, end, bytes, data_pages, index_pages;
    atomic_int done;
} Job;

static Job job;
// A later edit can reap the worker before the caller asks for its result.
// Keep the explicit request separate from any subsequent automatic cuts.
enum { IDLE, REQUESTED, READY };
static int manual_state;
static U manual_begin, manual_end, manual_bytes;
#ifdef NX_TABLE_FAULTS
static atomic_int hold;
#endif
static int pool_fd;
static const Page *pool;
static Manifest *live;
static U pool_slots, threshold, pending, copied_log, write_pages, write_index_pages;
static U wait_ns, pressure, concurrent, starts, max_wait, last_cut, last_begin, last_end;
static Page *arena, **available;
static U free_count;

static U index_pages(U items) { return (items * sizeof(Entry) + sizeof(Page)-1)/sizeof(Page); }
static U map_bytes(U items) { return sizeof(Image) + (slots+index_pages(items))*sizeof(Ref) + 4; }

static void *allocate(U bytes) {
    void *p = calloc(1, bytes ? bytes : 1);
    if (!p) fail("allocation");
    return p;
}

static const Page *stored(Ref ref) {
    return ref.slot ? &pool[ref.slot-1] : NULL;
}

static const Page *current(U k) {
    if (frames[k].dirty) return frames[k].dirty;
    if (job.frozen && job.frozen[k]) return job.frozen[k];
    return stored(live->refs[k]);
}

static void open_pages(void) {
    int src = open("table.pages", O_RDONLY | O_NOFOLLOW);
    int fresh = src < 0 && errno == ENOENT;
    struct stat st;
    if (fresh) {
        live = allocate(map_bytes(0));
    } else {
        if (src < 0 || fstat(src, &st) || !S_ISREG(st.st_mode) ||
            (U)st.st_size < map_bytes(0) || (U)st.st_size > map_bytes(meta[1])) fail("manifest size");
        live = allocate(st.st_size);
        if (pread(src, live, st.st_size, 0) != st.st_size || close(src)) fail("manifest read");
        Image h = live->head;
        uint32_t check;
        memcpy(&check, (char *)live + st.st_size - 4, 4);
        if (h.magic != PAGE_MAGIC || h.inode != inode || h.rows != meta[1] || h.column != meta[2] ||
            h.wide != meta[3] || h.pages != slots || h.items > meta[1] ||
            (U)st.st_size != map_bytes(h.items) || digest(live, st.st_size-4) != check)
            fail("manifest integrity");
        seq = h.seq;
    }
    pool_slots = 2*(slots+index_pages(meta[1]));
    U bytes = pool_slots*sizeof(Page);
    pool_fd = open("table.pool", O_RDWR | O_NOFOLLOW | (fresh ? O_CREAT : 0), 0600);
    if (pool_fd < 0 || fstat(pool_fd, &st) || !S_ISREG(st.st_mode) ||
        (fresh && ftruncate(pool_fd, bytes)) || (!fresh && (U)st.st_size != bytes)) fail("page pool");
    pool = mmap(NULL, bytes, PROT_READ, MAP_SHARED, pool_fd, 0);
    if (pool == MAP_FAILED) fail("map pool");
    if (fresh) return;

    count = live->head.items;
    heap_capacity = (count ? count : 1);
    heap_index = allocate(heap_capacity*sizeof(Entry));
    entries = heap_index;
    unsigned char *seen = allocate(pool_slots+1);
    for (U k = 0; k < slots+index_pages(count); ++k) {
        Ref ref = live->refs[k];
        if (!ref.slot && k < slots) continue;
        if (!ref.slot || ref.slot > pool_slots || seen[ref.slot] ||
            digest(stored(ref),sizeof(Page)) != ref.check) fail("pool page integrity");
        seen[ref.slot] = 1;
        if (k >= slots) {
            U offset = (k-slots)*sizeof(Page);
            U left = count*sizeof(Entry)-offset;
            memcpy((char *)heap_index+offset, stored(ref), left < sizeof(Page) ? left : sizeof(Page));
        }
    }
    free(seen);
}

void nt_boot(void) {
    struct stat st;
    if (owner < 0 || !entries || nt_changed() || fstat(fd,&st)) fail("wal base");
    inode = st.st_ino;
    slots = (meta[1]+SLOTS-1)/SLOTS;
    limit = getenv("NT_FRAMES") ? option("NT_FRAMES",10000) : 4096;
    if (limit < BATCH) fail("frame limit");
    threshold = limit*3/4;
    if (threshold < BATCH) threshold = BATCH;
    frames = allocate(slots*sizeof *frames);
    arena = allocate(limit*sizeof *arena);
    available = allocate(limit*sizeof *available);
    for (U k = 0; k < limit; ++k) available[free_count++] = &arena[k];
    open_pages();
#ifdef NX_TABLE_TRACE
    pages_end = ticks();
#endif
    log_fd = open("table.wal", O_RDWR | O_APPEND | O_NOFOLLOW | (live->head.magic ? 0 : O_CREAT), 0600);
    if (log_fd < 0 || fstat(log_fd,&st) || !S_ISREG(st.st_mode) || fsync(owner)) fail("wal open");
    log_size = st.st_size;
#ifdef NX_TABLE_TRACE
    log_open = ticks();
#endif
}

static int scratch(const char *path) {
    if (unlink(path) && errno != ENOENT) fail("stale scratch");
    int dest = open(path,O_RDWR | O_APPEND | O_CREAT | O_EXCL | O_NOFOLLOW,0600);
    if (dest < 0) fail("scratch");
    return dest;
}

enum { CHUNK = 64 };
typedef struct { U first, used; Page pages[CHUNK]; } Run;

static void send_run(Run *run) {
    if (!run->used) return;
    size_t size = run->used * sizeof(Page);
    if (pwrite(pool_fd,run->pages,size,(run->first-1)*sizeof(Page)) != (ssize_t)size)
        fail("write pages");
    run->used = 0;
}

// The worker only sees the frozen page pointers, a private index copy and
// the previous manifest. The writer can copy and change those same IDs.
static void *save_pages(void *unused) {
    (void)unused;
    job.begin = nt_now();
#ifdef NX_TABLE_FAULTS
    while (atomic_load(&hold)) usleep(500);
#endif
    Manifest *next = job.next;
    U old = slots+index_pages(live->head.items);
    U end = slots+index_pages(next->head.items);
    unsigned char *busy = allocate(pool_slots+1);
    for (U k = 0; k < old; ++k) busy[live->refs[k].slot] = 1;
    Run *run = allocate(sizeof *run);
    U pos = 1;
    for (U k = 0; k < end; ++k) {
        const Page *page = k < slots ? job.frozen[k] : &job.index[k-slots];
        const Page *prior = k < old ? stored(live->refs[k]) : NULL;
        if (!page || (prior && !memcmp(page,prior,sizeof(Page)))) {
            next->refs[k] = live->refs[k];
            continue;
        }
        while (pos <= pool_slots && busy[pos]) ++pos;
        if (pos > pool_slots) fail("pool capacity");
        if (run->used == CHUNK || run->first + run->used != pos) send_run(run);
        if (!run->used) run->first = pos;
        run->pages[run->used++] = *page;
        next->refs[k] = (Ref){pos++,digest(page,sizeof(Page))};
        if (k < slots) ++job.data_pages;
        else ++job.index_pages;
    }
    send_run(run);
    free(run);
    free(busy);
    fault("pages-written");
    if (fsync(pool_fd)) fail("pool sync");
    fault("pool-sync");
    U bytes = map_bytes(next->head.items);
    uint32_t check = digest(next,bytes-4);
    memcpy((char *)next+bytes-4,&check,4);
    int dest = scratch(".pages.next");
    write_all(dest,next,bytes);
    if (fsync(dest) || close(dest)) fail("sync manifest");
    fault("pages-sync");
    if (rename(".pages.next","table.pages")) fail("rename manifest");
    fault("pages-rename");
    if (fsync(owner)) fail("sync directory");
    fault("pages-dir");
    job.bytes = bytes+(job.data_pages+job.index_pages)*sizeof(Page);
    job.end = nt_now();
    atomic_store(&job.done,1);
    return NULL;
}

static int worker_done(void) { return atomic_load(&job.done); }
U nt_flushed(void) { return manual_state == READY || worker_done(); }

// Remove only the prefix covered by the durable manifest. The old complete
// log and its replacement both replay to exactly the same committed state.
static void trim_prefix(U cut) {
    if (!cut) return;
    if (cut > log_size) fail("wal prefix");
    U keep = log_size-cut;
    if (keep) {
        int next = scratch(".wal.next");
        char *tail = allocate(keep);
        if (pread(log_fd,tail,keep,cut) != (ssize_t)keep) fail("wal tail");
        write_all(next,tail,keep);
        free(tail);
        if (fsync(next)) fail("tail sync");
        fault("tail-sync");
        if (rename(".wal.next","table.wal")) fail("log rename");
        fault("tail-rename");
        if (fsync(owner) || close(log_fd)) fail("publish log");
        log_fd = next;
        copied_log += keep;
    } else if (ftruncate(log_fd,0) || fsync(log_fd)) fail("reset log");
    fault("log-reset");
    log_size = replay_at = keep;
}

static void finish_flush(void) {
    U start = nt_now();
#ifdef NX_TABLE_FAULTS
    atomic_store(&hold,0);
#endif
    if (!flushing || pthread_join(worker,NULL)) fail("join");
    trim_prefix(job.cut);
    free(live);
    live = job.next;
    for (U i = 0; i < slots; ++i)
        if (job.frozen[i]) available[free_count++] = job.frozen[i];
    if (free_count+dirty != limit) fail("frame accounting");
    free(job.index);
    free(job.frozen);
    job.frozen = NULL;
    pending = 0;
    flushing = 0;
    ++checkpoints;
    if (manual_state == REQUESTED) {
        manual_begin = job.begin;
        manual_end = job.end;
        manual_bytes = job.bytes;
        manual_state = READY;
    }
    last_begin = job.begin;
    last_end = job.end;
    total_bytes += job.bytes;
    write_pages += job.data_pages;
    write_index_pages += job.index_pages;
    total_ns += nt_now()-job.begin;
    U elapsed = nt_now()-start;
    wait_ns += elapsed;
    if (elapsed > max_wait) max_wait = elapsed;
}

void nt_drain(void) {
    if (flushing) finish_flush();
}

static void start_flush(void) {
    nt_drain();
    job.next = allocate(map_bytes(count));
    job.next->head = (Image){seq,inode,PAGE_MAGIC,meta[1],meta[2],meta[3],slots,count};
    job.index = allocate(index_pages(count)*sizeof(Page));
    if (count) memcpy(job.index,entries,count*sizeof(Entry));
    job.frozen = allocate(slots*sizeof(Page *));
    for (U k = 0; k < slots; ++k) {
        job.frozen[k] = frames[k].dirty;
        frames[k].dirty = NULL;
    }
    pending = dirty;
    dirty = 0;
    job.data_pages = job.index_pages = 0;
    job.cut = log_size;
    last_cut = seq;
    ++starts;
    atomic_store(&job.done,0);
#ifdef NX_TABLE_FAULTS
    atomic_store(&hold,getenv("NT_HOLD") != NULL);
#endif
    if (pthread_create(&worker,NULL,save_pages,NULL)) fail("flush");
    flushing = 1;
}

void nt_flush(void) {
    if (manual_state != IDLE) fail("outstanding manual checkpoint");
    start_flush();
    manual_state = REQUESTED;
}

void nt_join(void) {
    if (manual_state == REQUESTED) finish_flush();
    if (manual_state != READY) fail("no manual checkpoint");
    nt_print(manual_begin);
    nt_print(manual_end);
    nt_print(manual_bytes);
    manual_state = IDLE;
}

void nt_details(void) {
    nt_print(starts);
    nt_print(last_cut);
    nt_print(pending);
    nt_print(concurrent);
    nt_print(pressure);
    nt_print(wait_ns);
    nt_print(max_wait);
    nt_print(write_pages);
    nt_print(write_index_pages);
    nt_print(copied_log);
    nt_print(last_begin);
    nt_print(last_end);
}
