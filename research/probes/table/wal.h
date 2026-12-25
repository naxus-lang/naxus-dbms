// Single-owner WAL experiment. Keep the table immutable. The mutable columns
// share a page per 1024 dense IDs. Zero means "consult the base row".
#include <pthread.h>
#include <stddef.h>
#include <stdatomic.h>

enum { SLOTS = 1024, BATCH = 32, LOG_MAGIC = 0x314c4157, PAGE_MAGIC = 0x3247504e };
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
typedef struct { Page *dirty; } Frame;

static int owner = -1, log_fd = -1;
static U inode, seq, replay_at, log_size, dirty, limit, slots, high_water;
static U checkpoints, total_bytes, total_ns, replayed;
static Frame *frames;
static Record tx;
static U input_at;
static int replaying, flushing;
static Entry *heap_index;
static U heap_capacity;
static pthread_t worker;
_Static_assert(sizeof(Record)==416 && sizeof(Page)==4096 && sizeof(Image)==40, "table format");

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
#ifdef NX_TABLE_TRACE
    boot_start = ticks();
#endif
    owner = open(".", O_RDONLY | O_DIRECTORY);
    if (owner < 0 || flock(owner, LOCK_EX | LOCK_NB)) fail("wal owner");
}

#include "checkpoint.h"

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
#ifdef NX_TABLE_TRACE
    replay_end = ticks();
#endif
    return 0;
}

U nt_batch(void) {
    if (owner < 0) return nt_field();
#ifdef NX_TABLE_TRACE
    tracing();
#endif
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
#ifdef NX_TABLE_TRACE
    active->seq = tx.seq;
    active->replay = replaying;
    active->input = ticks();
    if (getenv("NT_TOUCH")) {
        U step = meta[2] ? 1 : 8 + meta[3]*(TEXT/4);
        U pitch = meta[2] ? meta[1] : 1;
        for (U i=0; i<tx.length; ++i) {
            U r = tx.changes[i].id-1;
            if (r >= meta[1]) fail("trace row");
            for (U j=0; j<3; ++j) (void)((volatile uint32_t *)data)[r*step+j*pitch];
        }
    }
    active->warm = ticks();
#endif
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
    const Page *page = current(r/SLOTS);
    return page ? page->slot[r%SLOTS] : 0;
}

// Called only after the Naxus merge has validated every key. The low byte
// stores score+1, the remaining bits hold the new state including tombstones.
void nt_commit(void) {
#ifdef NX_TABLE_TRACE
    active->validated = ticks();
#endif
    if (input_at != tx.length*3) fail("incomplete transaction");
    U needed = 0, distinct = 0, last_page = slots;
    for (U i = 0; i < tx.length; ++i) {
        U k = (tx.changes[i].id-1)/SLOTS;
        if (k >= slots) fail("page range");
        if (k != last_page) {
            ++distinct;
            if (!frames[k].dirty) ++needed;
        }
        last_page = k;
    }
    if (!replaying) {
        if (flushing && worker_done()) finish_flush();
        if (flushing && (needed > free_count || log_size >= 4096*sizeof tx)) {
            ++pressure;
            finish_flush();
        }
        if (!flushing && (dirty + needed > threshold || log_size >= 4096*sizeof tx)) {
            start_flush();
            needed = distinct;
            if (needed > free_count || log_size >= 4096*sizeof tx) {
                ++pressure;
                finish_flush();
            }
        }
        if (flushing && !worker_done()) ++concurrent;
        tx.check = digest(&tx, offsetof(Record, check));
#ifdef NX_TABLE_TRACE
        active->prepared = ticks();
#endif
#ifdef NX_TABLE_FAULTS
        write_all(log_fd, &tx, sizeof tx/2);
        fault("log-half");
        write_all(log_fd, (char *)&tx+sizeof tx/2, sizeof tx/2);
#else
        write_all(log_fd, &tx, sizeof tx);
#endif
        log_size += sizeof tx;
#ifdef NX_TABLE_TRACE
        active->appended = ticks();
#endif
        if (fsync(log_fd)) fail("sync log");
#ifdef NX_TABLE_TRACE
        active->synced = ticks();
#endif
        fault("log-sync");
    } else ++replayed;
    for (U i = 0; i < tx.length; ++i) {
        Change c = tx.changes[i];
        U r = c.id-1;
        Frame *f = &frames[r/SLOTS];
        if (!f->dirty) {
            if (!free_count) fail("increase NT_FRAMES for replay");
            const Page *prior = current(r/SLOTS);
            f->dirty = available[--free_count];
            if (prior) memcpy(f->dirty,prior,sizeof(Page));
            else memset(f->dirty,0,sizeof(Page));
            ++dirty;
            if (dirty+pending > high_water) high_water = dirty+pending;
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
#ifdef NX_TABLE_TRACE
    finish_trace();
#endif
}

// Sum one run at a time. Unmodified pages need no per-row overlay lookup.
// A zero slot falls back to the base score. State 2 omits a deleted ID.
U nt_span(U first, U end) {
    if (first > end || end > meta[1]) fail("span");
    U step = meta[2] ? 1 : 8 + meta[3]*(TEXT/4);
    U pitch = meta[2] ? meta[1] : 1;
    U total = 0;
    while (first < end) {
        U k = first/SLOTS;
        U stop = (k+1)*SLOTS < end ? (k+1)*SLOTS : end;
        const Page *page = current(k);
        if (!page) {
            if (step == 1) {
                for (U r = first; r < stop; ++r) total += data[r+pitch];
            } else {
                for (U r = first; r < stop; ++r) total += data[r*step+pitch];
            }
        } else {
            for (U r = first; r < stop; ++r) {
                uint32_t delta = page->slot[r%SLOTS];
                if (!delta) total += data[r*step+pitch];
                else if (delta < 512) total += (delta & 255)-1;
            }
        }
        first = stop;
    }
    return total;
}

void nt_shutdown(void) {
    nt_drain();
#ifdef NX_TABLE_TRACE
    dump_trace();
#endif
    free(frames);
    free(arena);
    free(available);
    free(live);
    free(building);
    free(heap_index);
    if (munmap((void *)pool,pool_slots*sizeof(Page)) || close(pool_fd) ||
        close(log_fd) || close(owner)) fail("close wal");
}
