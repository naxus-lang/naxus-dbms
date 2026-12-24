// Single-owner WAL experiment. Keep the table immutable. The mutable columns
// share a page per 1024 dense IDs. Zero means "consult the base row".
#include <pthread.h>
#include <stddef.h>
#include <stdatomic.h>

enum { SLOTS = 1024, BATCH = 32, LOG_MAGIC = 0x314c4157, PAGE_MAGIC = 0x3147504e };
typedef struct { uint32_t slot[SLOTS]; } Page;
typedef struct { uint32_t id, flag, score; } Change;
typedef struct {
    U seq, inode;
    uint32_t magic, length;
    Change changes[BATCH];
    uint32_t check, end;
} Record;
typedef struct {
    U seq, inode;
    uint32_t magic, rows, column, wide, pages, items;
} Image;
typedef struct { Page *dirty; const Page *clean; } Frame;

static int owner = -1, log_fd = -1;
static U inode, seq, replay_at, log_size, dirty, limit, slots, high_water;
static U checkpoints, total_bytes, total_ns, replayed;
static Frame *frames;
static void *image;
static size_t image_bytes;
static Record tx;
static U input_at;
static int replaying, flushing;
static Entry *heap_index;
static U heap_capacity;
static pthread_t worker;
static atomic_int completed;

U nt_flushed(void) { return atomic_load(&completed); }
static U flush_start, flush_end, flush_bytes;

static uint32_t digest(const void *ptr, size_t bytes) {
    const unsigned char *p = ptr;
    uint32_t v = 2166136261u;
    for (size_t i = 0; i < bytes; i += 4) {
        uint32_t x;
        memcpy(&x, p + i, 4);
        v = (v ^ x) * 16777619u;
    }
    return v;
}

static void write_all(int dest, const void *p, size_t len) {
    const char *s = p;
    while (len) {
        ssize_t done = write(dest, s, len);
        if (done < 0 && errno == EINTR) continue;
        if (done <= 0) fail("write");
        len -= (size_t)done;
        s += done;
    }
}

void nt_owner(void) {
    owner = open(".", O_RDONLY | O_DIRECTORY);
    if (owner < 0 || flock(owner, LOCK_EX | LOCK_NB)) fail("wal owner");
}

// An image contains the complete set of modified pages and the covering
// index at the same sequence number. Clean pages are backed by the map.
static void load_image(void) {
    int src = open("table.pages", O_RDONLY | O_NOFOLLOW);
    if (src < 0 && errno == ENOENT && !seq) return;
    struct stat st;
    if (src < 0 || fstat(src, &st) || !S_ISREG(st.st_mode) ||
        (U)st.st_size < sizeof(Image) + 4 ||
        (U)st.st_size > sizeof(Image) + slots * (sizeof(Page)+4) + meta[1]*sizeof(Entry)+4)
        fail("checkpoint size");
    image_bytes = st.st_size;
    image = mmap(NULL, image_bytes, PROT_READ, MAP_PRIVATE, src, 0);
    if (image == MAP_FAILED || close(src)) fail("map checkpoint");
    const Image *h = image;
    const char *end = (const char *)image + image_bytes - 4;
    if (h->magic != PAGE_MAGIC || h->inode != inode || h->rows != meta[1] ||
        h->column != meta[2] || h->wide != meta[3] || h->pages > slots ||
        h->items > meta[1] || (seq && h->seq != seq) ||
        image_bytes != sizeof *h + h->pages * (sizeof(Page)+4) + h->items*sizeof(Entry)+4 ||
        digest(image, image_bytes-4) != *(const uint32_t *)end) fail("checkpoint integrity");
    seq = h->seq;
    const char *p = (const char *)(h + 1);
    for (U i = 0; i < h->pages; ++i) {
        uint32_t k;
        memcpy(&k, p, 4);
        if (k >= slots || frames[k].clean) fail("page number");
        frames[k].clean = (const Page *)(p+4);
        p += 4 + sizeof(Page);
    }
    count = h->items;
    entries = (const Entry *)p;
}

void nt_boot(void) {
    struct stat st;
    if (owner < 0 || !entries || nt_changed() || fstat(fd, &st)) fail("wal base");
    inode = st.st_ino;
    slots = (meta[1]+SLOTS-1)/SLOTS;
    limit = getenv("NT_FRAMES") ? option("NT_FRAMES", 10000) : 4096;
    if (limit < BATCH) fail("frame limit");
    frames = calloc(slots, sizeof *frames);
    if (!frames) fail("page directory");
    load_image();
    log_fd = open("table.wal", O_RDWR | O_APPEND | O_NOFOLLOW | (image ? 0 : O_CREAT), 0600);
    if (log_fd < 0 || fstat(log_fd, &st) || !S_ISREG(st.st_mode) || fsync(owner)) fail("wal open");
    log_size = st.st_size;
}

// Checkpoint runs concurrently with read-only requests. The writer freezes
// its frames and index until join. Only the worker touches the timing fields.
static void *save_image(void *unused) {
    (void)unused;
    flush_start = nt_now();
    U pages = 0;
    for (U i = 0; i < slots; ++i) if (frames[i].dirty || frames[i].clean) ++pages;
    Image h = { seq, inode, PAGE_MAGIC, meta[1], meta[2], meta[3], pages, count };
    flush_bytes = sizeof h + pages*(4+sizeof(Page)) + count*sizeof(Entry) + 4;
    char *bytes = malloc(flush_bytes);
    if (!bytes) fail("image allocation");
    memcpy(bytes, &h, sizeof h);
    char *p = bytes + sizeof h;
    for (uint32_t i = 0; i < slots; ++i) {
        const Page *page = frames[i].dirty ? frames[i].dirty : frames[i].clean;
        if (!page) continue;
        memcpy(p, &i, 4);
        memcpy(p+4, page, sizeof *page);
        p += sizeof *page + 4;
    }
    if (count) memcpy(p, entries, count*sizeof(Entry));
    uint32_t check = digest(bytes, flush_bytes-4);
    memcpy(bytes+flush_bytes-4, &check, 4);
    if (unlink(".pages.next") && errno != ENOENT) fail("stale image");
    int dest = open(".pages.next", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (dest < 0) fail("create image");
    write_all(dest, bytes, flush_bytes);
    free(bytes);
    fault("pages-written");
    if (fsync(dest) || close(dest)) fail("sync image");
    fault("pages-sync");
    if (rename(".pages.next", "table.pages")) fail("rename image");
    fault("pages-rename");
    if (fsync(owner)) fail("sync directory");
    fault("pages-dir");
    flush_end = nt_now();
    atomic_store(&completed, 1);
    return NULL;
}

void nt_flush(void) {
    atomic_store(&completed, 0);
    if (flushing || pthread_create(&worker, NULL, save_image, NULL)) fail("flush");
    flushing = 1;
}

static void finish_flush(void) {
    if (!flushing || pthread_join(worker, NULL)) fail("join");
    flushing = 0;
    for (U i = 0; i < slots; ++i) {
        free(frames[i].dirty);
        frames[i] = (Frame){0};
    }
    dirty = 0;
    if (image && munmap(image, image_bytes)) fail("unmap checkpoint");
    image = NULL;
    free(heap_index);
    heap_index = NULL;
    heap_capacity = 0;
    load_image();
    if (!image || ftruncate(log_fd, 0) || fsync(log_fd)) fail("reset log");
    fault("log-reset");
    log_size = replay_at = 0;
    ++checkpoints;
    total_bytes += flush_bytes;
    total_ns += nt_now() - flush_start;
}

void nt_join(void) {
    finish_flush();
    nt_print(flush_start);
    nt_print(flush_end);
    nt_print(flush_bytes);
}

void nt_stats(void) {
    nt_print(seq);
    nt_print(replayed);
    nt_print(log_size);
    nt_print(dirty);
    nt_print(high_water);
    nt_print(checkpoints);
    nt_print(total_bytes);
    nt_print(total_ns);
}

static U previous;
U nt_replay(void) {
    while (log_size-replay_at >= sizeof tx) {
        if (pread(log_fd, &tx, sizeof tx, replay_at) != sizeof tx ||
            tx.magic != LOG_MAGIC || tx.inode != inode || tx.end != ~(uint32_t)LOG_MAGIC ||
            !tx.length || tx.length > BATCH || !tx.seq ||
            (previous && tx.seq != previous+1) ||
            tx.check != digest(&tx, offsetof(Record, check))) fail("record integrity");
        previous = tx.seq;
        replay_at += sizeof tx;
        if (tx.seq <= seq) continue;  // crash between checkpoint and log reset
        if (tx.seq != seq+1) fail("record sequence");
        replaying = 1;
        input_at = 0;
        return 1;
    }
    if (log_size > replay_at) {
        if (ftruncate(log_fd, replay_at) || fsync(log_fd)) fail("truncate torn tail");
        log_size = replay_at;
    }
    replaying = 0;
    return 0;
}

U nt_batch(void) {
    if (owner < 0) return nt_field();
    if (flushing) fail("edit during flush");
    if (!replaying) {
        memset(&tx, 0, sizeof tx);
        tx.length = nt_field();
        if (!tx.length || tx.length > BATCH) fail("batch length");
        tx.seq = seq + 1;
        tx.inode = inode;
        tx.magic = LOG_MAGIC;
        tx.end = ~(uint32_t)LOG_MAGIC;
        for (U i = 0; i < tx.length; ++i) {
            Change *c = &tx.changes[i];
            c->id = nt_field();
            c->flag = nt_field();
            c->score = nt_field();
        }
    }
    input_at = 0;
    return tx.length;
}

U nt_change(void) {
    if (owner < 0) return nt_field();
    if (input_at >= tx.length * 3) fail("batch field");
    Change *c = &tx.changes[input_at/3];
    switch (input_at++ % 3) {
        case 0: return c->id;
        case 1: return c->flag;
        default: return c->score;
    }
}

U nt_overlay(U r) {
    if (r >= meta[1]) fail("row");
    const Frame *f = &frames[r/SLOTS];
    const Page *page = f->dirty ? f->dirty : f->clean;
    return page ? page->slot[r%SLOTS] : 0;
}

// Called only after the Naxus merge has validated every key. The low byte
// stores score+1, the remaining bits hold the new state including tombstones.
void nt_commit(void) {
    if (input_at != tx.length*3 || flushing) fail("incomplete transaction");
    U needed = 0, last_page = slots;
    for (U i = 0; i < tx.length; ++i) {
        U k = (tx.changes[i].id-1)/SLOTS;
        if (k >= slots) fail("page range");
        if (!frames[k].dirty && k != last_page) ++needed;
        last_page = k;
    }
    if (dirty + needed > limit || (!replaying && log_size >= 4096*sizeof tx)) {
        if (replaying) fail("increase NT_FRAMES for replay");
        nt_flush();
        finish_flush();
    }
    if (!replaying) {
        tx.check = digest(&tx, offsetof(Record, check));
#ifdef NX_TABLE_FAULTS
        write_all(log_fd, &tx, sizeof tx/2);
        fault("log-half");
        write_all(log_fd, (char *)&tx+sizeof tx/2, sizeof tx/2);
#else
        write_all(log_fd, &tx, sizeof tx);
#endif
        log_size += sizeof tx;
        if (fsync(log_fd)) fail("sync log");
        fault("log-sync");
    } else ++replayed;
    for (U i = 0; i < tx.length; ++i) {
        Change c = tx.changes[i];
        U r = c.id-1;
        Frame *f = &frames[r/SLOTS];
        if (!f->dirty) {
            f->dirty = calloc(1, sizeof(Page));
            if (!f->dirty) fail("frame allocation");
            if (f->clean) memcpy(f->dirty, f->clean, sizeof(Page));
            if (++dirty > high_water) high_water = dirty;
        }
        f->dirty->slot[r%SLOTS] = (c.flag << 8) | (c.score+1);
    }
    Entry *old = heap_index;
    U old_capacity = heap_capacity;
    if (!building) {
        building = malloc(sizeof(Entry));
        if (!building) fail("empty index");
        capacity = 1;
    }
    entries = heap_index = building;
    heap_capacity = capacity;
    count = used;
    building = old;
    capacity = old_capacity;
    used = 0;
    seq = tx.seq;
    if (!replaying) fault("log-apply");
}

void nt_shutdown(void) {
    if (flushing) finish_flush();
    for (U i = 0; i < slots; ++i) free(frames[i].dirty);
    free(frames);
    free(building);
    free(heap_index);
    if (image && munmap(image, image_bytes)) fail("unmap");
    if (close(log_fd) || close(owner)) fail("close wal");
}
