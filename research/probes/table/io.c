// File and clock adapter for the fixed-width table experiment. Private test
// directory, one process per file. The wal command owns a separate log and page image.
#include <fcntl.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef uint64_t U;
enum { HEADER = 4096, TEXT = 512 };
static int fd;
static uint32_t *data;
static void *base;
static U words, size;
static const uint32_t magic = 0x3154424e;
static uint32_t meta[4];

// Optional tail after the original data and key vector. Its input fields
// (id, score, published) are immutable under the probe's five-column update.
typedef struct { uint32_t id, score; } Entry;
typedef struct { uint32_t magic, count, check, version; } Footer;
static const uint32_t index_magic = 0x5849504e;
static U mapped, count, used, capacity;
static Entry *building;
static const Entry *entries;

static void fail(const char *what) {
    fprintf(stderr, "invalid table or failed operation: %s\n", what);
    exit(2);
}

static int option(const char *name, long max) {
    const char *s = getenv(name);
    char *end;
    if (!s || !*s) fail(name);
    long v = strtol(s, &end, 10);
    if (*end || v < 0 || v > max) fail(name);
    return (int)v;
}

// Cheap accidental-corruption check over the two stored words per entry.
static uint32_t checksum(const Entry *items, U length) {
    uint32_t hash = 2166136261u;
    for (U i = 0; i < length; ++i) {
        hash = (hash ^ items[i].id) * 16777619u;
        hash = (hash ^ items[i].score) * 16777619u;
    }
    return hash;
}

static void open_index(void) {
    if (mapped == size) return;
    if (mapped < size + sizeof(Footer)) fail("short index");
    Footer footer;
    memcpy(&footer, (char *)base + mapped - sizeof footer, sizeof footer);
    if (footer.magic != index_magic || footer.version != 1 || footer.count > meta[1] ||
        mapped != size + sizeof footer + sizeof(Entry) * footer.count) fail("index length");
    entries = (const Entry *)((char *)base + size);
    count = footer.count;
    if (checksum(entries, count) != footer.check) fail("index check");
}

// Zero means absent, one means a valid index with no qualifying rows.
U nt_index(void) { return entries ? count + 1 : 0; }

U nt_score(U at) {
    if (!entries || at >= count) fail("index offset");
    return entries[at].score;
}

void nt_add(U id, U score) {
    if (used >= meta[1] || !id || id > UINT32_MAX || score > UINT32_MAX ||
        (used && id <= building[used - 1].id)) fail("index entry");
    if (used == capacity) {
        capacity = capacity ? capacity * 2 : 128;
        Entry *next = realloc(building, capacity * sizeof *next);
        if (!next) fail("index allocation");
        building = next;
    }
    building[used++] = (Entry){(uint32_t)id, (uint32_t)score};
}

static void write_index(void) {
    Footer footer = { index_magic, (uint32_t)used, checksum(building, used), 1 };
    ssize_t bytes = (ssize_t)(used * sizeof(Entry));
    if ((bytes && pwrite(fd, building, bytes, size) != bytes) ||
        pwrite(fd, &footer, sizeof footer, size + bytes) != sizeof footer ||
        ftruncate(fd, size + bytes + sizeof footer)) fail("write index");
    free(building);
    building = NULL;
}

void nt_seal(void) {
    if (entries) fail("index already present");
    write_index();
    if (fsync(fd)) fail("sync index");
}

#include "publish.h"
#ifdef NX_TABLE_TRACE
    #include "trace.h"
#endif
U nt_now(void);
void nt_print(U x);
#include "wal.h"

U nt_open(U create) {
    fd = open(directory < 0 ? "table.bin" : staging, (owner < 0 ? O_RDWR : O_RDONLY) | O_NOFOLLOW | (create ? O_CREAT | O_EXCL : 0), 0600);
    if (fd < 0 || flock(fd, (owner < 0 ? LOCK_SH : LOCK_EX) | LOCK_NB)) fail("open");
    if (owner < 0 && (!access("table.wal", F_OK) || !access("table.pages", F_OK)))
        fail("use wal mode");
    if (create) {
        meta[0] = magic;
        meta[1] = option("NT_COUNT", 10000000);
        meta[2] = option("NT_COLUMN", 1);
        meta[3] = option("NT_WIDE", 1);
    } else if (pread(fd, meta, sizeof meta, 0) != sizeof meta) fail("header");
    if (meta[0] != magic || meta[1] < 1024 || meta[1] > 10000000 ||
        meta[2] > 1 || meta[3] > 1) fail("metadata");
    // Eight numeric fields, optional text, and one sorted key per row.
    words = (U)meta[1] * (9 + meta[3] * (TEXT / 4));
    size = HEADER + words * 4;
    struct stat st;
    if (create && ftruncate(fd, size)) fail("truncate");
    if (fstat(fd, &st) || !S_ISREG(st.st_mode) || (U)st.st_size < size ||
        (U)st.st_size > size + sizeof(Footer) + meta[1] * sizeof(Entry)) fail("length");
    mapped = (U)st.st_size;
    base = mmap(NULL, mapped, PROT_READ | (owner < 0 ? PROT_WRITE : 0), MAP_SHARED, fd, 0);
    if (base == MAP_FAILED) fail("mmap");
    data = (uint32_t *)((char *)base + HEADER);
    if (create) memcpy(base, meta, sizeof meta);
    open_index();
#ifdef NX_TABLE_PROFILE
    if (directory >= 0) fault("mapped");
#endif
    return meta[1];
}

U nt_column(void) { return meta[2]; }
U nt_wide(void) { return meta[3]; }

U nt_get(U p) {
    if (p >= words) fail("read");
#ifdef NX_TABLE_TRACE
    if (active) {
        U a = ticks();
        U value = ((volatile uint32_t *)data)[p];
        U ns = ticks()-a;
        if (p >= words-meta[1]) {
            active->keys += ns;
            if (ns > active->max_key) active->max_key = ns;
        } else {
            active->rows += ns;
            if (ns > active->max_row) active->max_row = ns;
        }
        return value;
    }
#endif
#ifdef NX_TABLE_PROFILE
    if (directory >= 0) {
        U start = nt_now();
        U value = ((volatile uint32_t *)data)[p];
        get_ns += nt_now() - start;
        return value;
    }
#endif
    return data[p];
}

void nt_put(U p, U v) {
    if (p >= words || v > UINT32_MAX) fail("write");
    uint32_t word = (uint32_t)v;
    if (directory >= 0) {
#ifdef NX_TABLE_PROFILE
        U start = nt_now();
#endif
        if (pwrite(fd, &word, sizeof word, HEADER + p * 4) != sizeof word) fail("patch");
#ifdef NX_TABLE_PROFILE
        patch_ns += nt_now() - start;
#endif
    } else {
        data[p] = word;
    }
}

U nt_text(U p, U id, U create) {
    if (!meta[3] || p > words - TEXT / 4 || id > meta[1]) fail("body");
    char body[TEXT];
    memset(body, 'x', sizeof body);
    for (int i = TEXT - 1; i >= TEXT - 8; --i, id /= 10) body[i] = '0' + id % 10;
    if (create) memcpy(data + p, body, TEXT);
    return create || memcmp(data + p, body, TEXT) == 0;
}

void nt_sync(void) {
    if (msync(base, size, MS_SYNC) || fsync(fd)) fail("sync");
}

void nt_close(void) {
    if (munmap(base, mapped) || close(fd)) fail("close");
}

U nt_now(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) fail("clock");
    return (U)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

U nt_next(void) {
    U command;
    if (scanf("%" SCNu64, &command) != 1) return 0;
    if (command > 100000000) fail("command");
    return command;
}

void nt_print(U x) { printf("%" PRIu64 " ", x); }
void nt_done(void) { putchar('\n'); fflush(stdout); }
