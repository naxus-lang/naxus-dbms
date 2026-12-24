// Bounded byte buffers and POSIX I/O. Tree layout, routing, ordered COPY
// validation and all decisions about splitting pages live in Native Naxus.
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/clonefile.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>

typedef uint64_t U;
enum { SLOTS = 38, CAP = 131072, CHUNK = 1048576 };
static unsigned char pages[SLOTS][CAP], input[2*CHUNK], output[CHUNK];
// The batch slot holds complete validated COPY records. Index operations
// and key ordering stay in Naxus. Large loads and scans never touch it.
enum { BATCH = 35, BATCH_BYTES = 64*1024*1024 };
static unsigned char changes[BATCH_BYTES];
static size_t begin, end;
static int input_fd = STDIN_FILENO;
static FILE *spool;
static unsigned char sequential[CHUNK];
static U window, available, next_read;
static int store = -1, dir = -1, pending;
static FILE *sink;
static char temp[] = ".bulk.XXXXXX";
static U size, start, reads, transferred;

static U nanos(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) exit(7);
    return (U)t.tv_sec*1000000000 + t.tv_nsec;
}
// tree.nxb is an atomically replaced 32-byte descriptor. It selects a
// data file and an immutable prefix. No writer modifies a committed byte.
enum { HEAD = 32 };
static char nodes[32], previous[32];
static U token, head_bytes;
static int new_nodes, appending;

#ifdef NX_PROFILE
static U opened, resumed, encoded, flushed, synced, prepared, presync, switched;
static U read_time, write_time;
#define MARK(name) (name = nanos())
#else
#define MARK(name) ((void)0)
#endif
#ifdef NX_FAULTS
#include <signal.h>
static void boundary(const char *name) {
    const char *point = getenv("NX_BULK_KILL");
    if (point && !strcmp(point,name)) kill(getpid(), SIGKILL);
}
#else
#define boundary(name) ((void)0)
#endif

static void discard(void) {
    if (pending) unlink(temp);
    if (new_nodes) unlink(nodes);
}
static int syncfd(int fd) {
    int r;
    do r = fsync(fd); while (r < 0 && errno == EINTR);
    return r;
}
static U unpack(const unsigned char *p, int n) {
    U v = 0;
    while (n--) v = (v<<8) | *p++;
    return v;
}
static void pack(unsigned char *p, int n, U v) {
    while (n) { p[--n] = (unsigned char)v; v >>= 8; }
}
static void data_name(void) {
    snprintf(nodes, sizeof(nodes), "nodes.%016llx", (unsigned long long)token);
}

// Pin both the file descriptor and its committed length. Replacement may
// unlink an old name between opens. Retry only if the descriptor changed.
static int snapshot(int writable) {
    for (;;) {
        int h = open("tree.nxb", O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (h < 0) return 7;
        struct stat st;
        if (fstat(h, &st) || !S_ISREG(st.st_mode)) { close(h); return 7; }
        unsigned char b[HEAD];
        if (pread(h,b,HEAD,0) != HEAD) { close(h); return 2; }
        if (st.st_size >= 72 && !memcmp(b,"NXP1",4)) {
            // Original single-file snapshot, read as-is. Only its first
            // append needs a private clone to migrate to the new layout.
            store = h;
            size = st.st_size;
            return 0;
        }
        U limit = unpack(b+12,8);
        if (st.st_size != HEAD || memcmp(b,"NXH1",4) ||
            unpack(b+28,4) != crc32(0,b,28) || limit < 72 ||
            limit > INT64_MAX || unpack(b+20,8) != ~limit) {
            close(h);
            return 2;
        }
        token = unpack(b+4,8);
        data_name();
        store = open(nodes, (writable ? O_RDWR : O_RDONLY)|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (store < 0) {
            int code = errno == ENOENT ? 2 : 7;
            struct stat current;
            int retry = !lstat("tree.nxb",&current) && current.st_ino != st.st_ino;
            close(h);
            if (retry) continue;
            return code;
        }
        close(h);
        if (fstat(store,&st) || !S_ISREG(st.st_mode)) return 7;
        if ((U)st.st_size < limit) return 2;
        size = limit;
        head_bytes = HEAD;
        return 0;
    }
}

static int create_nodes(int legacy) {
    arc4random_buf(&token, sizeof(token));
    data_name();
    if (legacy) {
        if (fclonefileat(store,dir,nodes,0)) return -1;
        new_nodes = 1;
        return open(nodes, O_RDWR|O_NOFOLLOW|O_CLOEXEC);
    }
    int fd = open(nodes,O_RDWR|O_CREAT|O_EXCL|O_CLOEXEC,0600);
    if (fd >= 0) new_nodes = 1;
    return fd;
}

U bk_open(U mode) {
    start = nanos();
    if (mode == 3 || mode == 4) {
        int err = snapshot(0);
        if (err) return err;
        if (setvbuf(stdout, (char *)output, _IOFBF, CHUNK)) return 7;
        return 0;
    }
    dir = open(".", O_RDONLY|O_DIRECTORY|O_CLOEXEC);
    if (dir < 0) return 7;
    if (flock(dir, LOCK_EX|LOCK_NB)) return errno == EWOULDBLOCK ? 9 : 7;
    struct stat st;
    if (lstat("tree.nxb", &st) == 0) {
        if (mode == 1 || !S_ISREG(st.st_mode)) return 10;
    } else if (errno != ENOENT || mode != 1) return 7;
    if (atexit(discard)) return 7;
    appending = mode >= 5;
    int fd;
    if (appending) {
        int err = snapshot(1);
        if (err) return err;
        fd = head_bytes ? dup(store) : create_nodes(1);
    } else {
        if (mode == 2) {
            // A full replacement can also recover a damaged snapshot.
            if (!snapshot(0) && head_bytes) strcpy(previous, nodes);
            if (store >= 0) close(store);
            store = -1;
            size = 0;
        }
        fd = create_nodes(0);
    }
    if (fd < 0) return 7;
    sink = fdopen(fd, "r+b");
    if (!sink || setvbuf(sink, (char *)output, _IOFBF, CHUNK)) return 7;
    MARK(opened);
    return 0;
}

U bk_size(void) { return size; }
U bk_resume(void) {
    // Edits continue to pread old pages while appending new ones.
    if (!sink || store < 0) return 7;
    // Only an aborted append can leave an uncommitted suffix.
    int fd = fileno(sink);
    struct stat st;
    if (fstat(fd,&st) || (U)st.st_size < size) return 7;
    if ((U)st.st_size > size && ftruncate(fd,(off_t)size)) return 7;
    if (fseeko(sink,(off_t)size,SEEK_SET)) return 7;
    MARK(resumed);
    return 0;
}

static int publish(void) {
    unsigned char b[HEAD] = {'N','X','H','1'};
    pack(b+4,8,token);
    pack(b+12,8,size);
    pack(b+20,8,~size);
    pack(b+28,4,crc32(0,b,28));
    int h = mkstemp(temp);
    if (h < 0) return 7;
    pending = 1;
    if (write(h,b,HEAD) != HEAD || syncfd(h) || close(h)) return 7;
    MARK(prepared);
    boundary("head");
    if (syncfd(dir)) return 7;
    MARK(presync);
    boundary("ready");
    if (rename(temp,"tree.nxb")) {
        if (errno != EIO) return 7;
        new_nodes = 0;  // Rename outcome unknown. Never discard possible live data.
        return 8;
    }
    new_nodes = pending = 0;
    head_bytes = HEAD;
    MARK(switched);
    boundary("renamed");
    if (syncfd(dir)) return 8;
    boundary("published");
    if (previous[0]) unlink(previous); // old readers already hold their own fd
    return 0;
}

U bk_need(U n) {
    if (n > CAP) exit(2);
    if (end-begin < n) {
        memmove(input, input+begin, end-begin);
        end -= begin;
        begin = 0;
        while (end < n) {
            ssize_t k = read(input_fd, input+end, CHUNK);
            if (k < 0 && errno == EINTR) continue;
            if (k < 0) exit(7);
            if (!k) break;
            end += k;
        }
    }
    return end-begin;
}
void bk_take(U n) {
    if (n > end-begin) exit(2);
    begin += n;
}
static unsigned char *ptr(U s, U p, U n) {
    U cap = s == BATCH ? BATCH_BYTES : (s ? CAP : end-begin);
    if (s >= SLOTS || p > cap || n > cap-p) exit(2);
    if (s == BATCH) return changes+p;
    return (s ? pages[s] : input+begin)+p;
}
// A single temporary stream lets a non-seekable bulk import place its
// entire index after the values. It is neither published nor reused.
void bk_stage(U s, U bytes) {
    if (!spool) {
        spool = tmpfile();
        if (!spool || setvbuf(spool, NULL, _IOFBF, CHUNK)) exit(7);
    }
    if (fwrite(ptr(s,0,bytes),1,bytes,spool) != bytes) exit(7);
}
void bk_replay(void) {
    if (!spool || fflush(spool) || fseeko(spool,0,SEEK_SET)) exit(7);
    input_fd = fileno(spool);
    begin = end = 0;
}
U bk_get(U s, U p, U n) {
    unsigned char *a = ptr(s, p, n);
    U v = 0;
    if (n > 8) exit(2);
    for (U i=0; i<n; i++) v = (v<<8) | a[i];
    return v;
}
void bk_set(U s, U p, U n, U v) {
    unsigned char *a = ptr(s, p, n);
    if (!s || n > 8) exit(2);
    while (n) { a[--n] = (unsigned char)v; v >>= 8; }
    if (v) exit(2);
}
void bk_move(U dst, U offset, U src, U at, U n) {
    if (!dst) exit(2);
    memmove(ptr(dst,offset,n), ptr(src,at,n), n);
}
int bk_compare(U left, U a, U right, U b, U n) {
    return memcmp(ptr(left,a,n), ptr(right,b,n), n);
}
// Caller includes the final four checksum bytes in each on-disk length.
U bk_write(U s, U bytes) {
    if (!s || bytes < 4) exit(2);
    unsigned char *data = ptr(s,0,bytes);
    bk_set(s,bytes-4,4,crc32(0,data,(uInt)bytes-4));
#ifdef NX_PROFILE
    U t = nanos();
#endif
    if (fwrite(data,1,bytes,sink) != bytes) exit(7);
#ifdef NX_PROFILE
    write_time += nanos()-t;
#endif
    U pos = size;
    size += bytes;
    return pos;
}
static void fetch(unsigned char *data, U offset, U bytes) {
    for (U p=0; p<bytes;) {
        ssize_t n = pread(store, data+p, bytes-p, (off_t)(offset+p));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) exit(7);
        if (!n) exit(2);
        p += n;
    }
}
U bk_read(U s, U offset, U bytes) {
    if (!s || bytes < 4 || offset > size || bytes > size-offset) return 0;
    unsigned char *data = ptr(s,0,bytes);
#ifdef NX_PROFILE
    U t = nanos();
#endif
    // Only read ahead after consecutive payload requests. A random
    // lookup does not need the whole window. Never exceed the snapshot.
    if (s == 36) {
        if (offset < window || offset+bytes > window+available) {
            if (next_read && offset == next_read) {
                window = offset;
                available = size-offset < CHUNK ? size-offset : CHUNK;
                fetch(sequential,window,available);
            }
        }
        if (offset >= window && offset+bytes <= window+available)
            memcpy(data,sequential+(offset-window),bytes);
        else fetch(data,offset,bytes);
        next_read = offset+bytes;
    } else fetch(data,offset,bytes);
#ifdef NX_PROFILE
    if (resumed) read_time += nanos()-t;
#endif
    ++reads;
    transferred += bytes;
    return bk_get(s,bytes-4,4) == crc32(0,data,(uInt)bytes-4);
}
void bk_out(U s, U at, U n) {
    if (fwrite(ptr(s,at,n),1,n,stdout) != n) exit(7);
}
U bk_end(U rows, U height, U leaves, U blocks) {
    if (sink) {
        if (store >= 0 && close(store)) return 7;
        MARK(encoded);
        if (fflush(sink)) return 7;
        MARK(flushed);
        boundary("written");
        if (syncfd(fileno(sink)) || fclose(sink)) return 7;
        MARK(synced);
        boundary("data");
        int err = publish();
        if (err) return err;
    } else if (fflush(stdout) || close(store)) return 7;
#ifdef NX_PROFILE
    if (appending) {
        U published = nanos();
        U parts[] = {opened-start, resumed-opened, encoded-resumed,
                     flushed-encoded, synced-flushed, prepared-synced,
                     presync-prepared, switched-presync, published-switched};
        for (size_t i = 0; i < sizeof(parts)/sizeof(*parts); i++)
            fprintf(stderr, "%s%llu", i ? "," : "[", (unsigned long long)parts[i]);
        fputs("]\n", stderr);
    }
#endif
#ifdef NX_PROFILE
#define PROFILE_FIELDS "\"read_ns\":%llu,\"write_ns\":%llu,"
#define PROFILE_ARGS (unsigned long long)read_time, (unsigned long long)write_time,
#else
#define PROFILE_FIELDS
#define PROFILE_ARGS
#endif
    fprintf(stderr,"{" PROFILE_FIELDS "\"ns\":%llu,\"rows\":%llu,\"levels\":%llu,\"leaves\":%llu,"
            "\"blocks\":%llu,\"bytes\":%llu,\"head_bytes\":%llu,\"reads\":%llu,\"read_bytes\":%llu}\n",
            PROFILE_ARGS (unsigned long long)(nanos()-start), (unsigned long long)rows,
            (unsigned long long)height, (unsigned long long)leaves,
            (unsigned long long)blocks, (unsigned long long)(size+head_bytes), (unsigned long long)head_bytes,
            (unsigned long long)reads, (unsigned long long)transferred);
    return 0;
}
