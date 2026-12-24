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
enum { SLOTS = 36, CAP = 131072, CHUNK = 1048576 };
static unsigned char pages[SLOTS][CAP], input[2*CHUNK], output[CHUNK];
static size_t begin, end;
static int store = -1, dir = -1, pending;
static FILE *sink;
static char temp[] = ".bulk.XXXXXX";
static U size, start, reads, transferred;

static U nanos(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) exit(7);
    return (U)t.tv_sec*1000000000 + t.tv_nsec;
}
// Compile these timestamps only into the separate diagnostic executable.
#ifdef NX_PROFILE
static U before_clone, cloned, resumed, encoded, flushed, synced;
#define MARK(name) (name = nanos())
#else
#define MARK(name) ((void)0)
#endif

static void discard(void) {
    if (pending) unlink(temp);
}
static int syncfd(int fd) {
    int r;
    do r = fsync(fd); while (r < 0 && errno == EINTR);
    return r;
}
U bk_open(U mode) {
    start = nanos();
    if (mode == 1 || mode == 2 || mode == 5) {
        dir = open(".", O_RDONLY|O_DIRECTORY|O_CLOEXEC);
        if (dir < 0) return 7;
        if (flock(dir, LOCK_EX|LOCK_NB)) return errno == EWOULDBLOCK ? 9 : 7;
        struct stat st;
        if (lstat("tree.nxb", &st) == 0) {
            if (mode == 1 || !S_ISREG(st.st_mode)) return 10;
        } else if (errno != ENOENT || mode != 1) return 7;
        if (atexit(discard)) return 7;
        int fd = mkstemp(temp);
        if (fd < 0) return 7;
        pending = 1;
        if (mode == 5) {
            // Clone the pinned version into a private inode before trimming
            // its right edge. Do not fall back to an unmeasured full copy.
            store = open("tree.nxb", O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
            if (store < 0 || fstat(store, &st) || !S_ISREG(st.st_mode)) return 7;
            size = st.st_size;
            if (close(fd) || unlink(temp)) return 7;
            pending = 0;
            MARK(before_clone);
            if (fclonefileat(store, dir, temp, 0)) return 7;
            MARK(cloned);
            pending = 1;
            fd = open(temp, O_WRONLY|O_NOFOLLOW|O_CLOEXEC);
            if (fd < 0) return 7;
        }
        sink = fdopen(fd, "wb");
        if (!sink || setvbuf(sink, (char *)output, _IOFBF, CHUNK)) return 7;
    } else {
        struct stat st;
        store = open("tree.nxb", O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
        if (store < 0 || fstat(store, &st) || !S_ISREG(st.st_mode)) return 7;
        size = st.st_size;
        if (setvbuf(stdout, (char *)output, _IOFBF, CHUNK)) return 7;
    }
    return 0;
}
U bk_size(void) { return size; }
U bk_trim(U at) {
    if (!sink || store < 0 || at > size) return 7;
    if (close(store) || ftruncate(fileno(sink), (off_t)at) || fseeko(sink, (off_t)at, SEEK_SET)) return 7;
    store = -1;
    size = at;
    MARK(resumed);
    return 0;
}

U bk_need(U n) {
    if (n > CAP) exit(2);
    if (end-begin < n) {
        memmove(input, input+begin, end-begin);
        end -= begin;
        begin = 0;
        while (end < n) {
            ssize_t k = read(STDIN_FILENO, input+end, CHUNK);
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
    U cap = s ? CAP : end-begin;
    if (s >= SLOTS || p > cap || n > cap-p) exit(2);
    return (s ? pages[s] : input+begin)+p;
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
    if (fwrite(data,1,bytes,sink) != bytes) exit(7);
    U pos = size;
    size += bytes;
    return pos;
}
U bk_read(U s, U offset, U bytes) {
    if (!s || bytes < 4 || offset > size || bytes > size-offset) return 0;
    unsigned char *data = ptr(s,0,bytes);
    for (U p=0; p<bytes;) {
        ssize_t n = pread(store, data+p, bytes-p, (off_t)(offset+p));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) exit(7);
        if (!n) return 0;
        p += n;
    }
    ++reads;
    transferred += bytes;
    return bk_get(s,bytes-4,4) == crc32(0,data,(uInt)bytes-4);
}
void bk_out(U s, U at, U n) {
    if (fwrite(ptr(s,at,n),1,n,stdout) != n) exit(7);
}
U bk_end(U rows, U height, U leaves, U blocks) {
    if (sink) {
        MARK(encoded);
        if (fflush(sink)) return 7;
        MARK(flushed);
        if (syncfd(fileno(sink)) || fclose(sink)) return 7;
        MARK(synced);
        if (syncfd(dir)) return 7;
        if (rename(temp,"tree.nxb")) return errno == EIO ? 8 : 7;
        pending = 0;
        if (syncfd(dir)) return 8;
    } else if (fflush(stdout) || close(store)) return 7;
#ifdef NX_PROFILE
    if (cloned) {
        U published = nanos();
        U parts[] = {before_clone-start, cloned-before_clone, resumed-cloned,
                     encoded-resumed, flushed-encoded, synced-flushed, published-synced};
        for (size_t i = 0; i < sizeof(parts)/sizeof(*parts); i++)
            fprintf(stderr, "%s%llu", i ? "," : "[", (unsigned long long)parts[i]);
        fputs("]\n", stderr);
    }
#endif
    fprintf(stderr,"{\"ns\":%llu,\"rows\":%llu,\"levels\":%llu,\"leaves\":%llu,"
            "\"blocks\":%llu,\"bytes\":%llu,\"reads\":%llu,\"read_bytes\":%llu}\n",
            (unsigned long long)(nanos()-start), (unsigned long long)rows,
            (unsigned long long)height, (unsigned long long)leaves,
            (unsigned long long)blocks, (unsigned long long)size,
            (unsigned long long)reads, (unsigned long long)transferred);
    return 0;
}
