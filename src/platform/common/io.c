// Bounded byte buffers and POSIX I/O. Tree layout, routing, ordered COPY
// validation and all decisions about splitting pages live in Native Naxus.
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#ifdef __APPLE__
#include <sys/clonefile.h>
#else
#include <linux/falloc.h>
#endif
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <zlib.h>

typedef unsigned long long U;
_Static_assert(sizeof(U)==8, "64-bit storage words");
enum { SLOTS = 38, CAP = 131072, CHUNK = 1048576 };
#if defined(NX_EMBEDDED) && !defined(NX_EMBEDDED_SQL)
// KV ranges check one value at the slot base on each row. Preserve the
// alignment for copies and CRC reads independently of the link layout.
_Static_assert(CAP%32==0, "aligned KV slots");
_Alignas(32) static unsigned char pages[SLOTS][CAP];
static unsigned char input[2*CHUNK], output[CHUNK];
#else
static unsigned char pages[SLOTS][CAP], input[2*CHUNK], output[CHUNK];
#endif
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
// The first 32 bytes of tree.nxb identify a data file and committed length.
// NXH2 also publishes a root and the reusable parts of the committed prefix.
enum { HEAD = 32 };
static char nodes[32], previous[32];
static U token, head_bytes;
#ifdef NX_SQL
#include "value-crc.h"
#include "src/engine/snapshot/branch-api.h"
#include "src/engine/snapshot/view-api.h"
static int branch_peer = -1;
static U branch_limit, branch_budget, branch_token;
static void branch_fetch(unsigned char *out, U pos, U n);
#ifdef NX_FAULTS
// Count actual positional reads from the start of pinning through root capture.
static BranchBase *watch_pin;
static ssize_t observed_pread(int fd, void *buf, size_t bytes, off_t at) {
    ssize_t n=pread(fd,buf,bytes,at);
    if (watch_pin && n>0) {
        if (fd==store) watch_pin->node_reads+=n;
        else watch_pin->metadata_reads+=n;
    }
    return n;
}
#endif
#endif

#if defined(NX_FAULTS) && defined(NX_SQL)
#define node_pread observed_pread
#else
#define node_pread pread
#endif

// Tree references remain logical. The private file contains only the suffix.
static U file_offset(U pos) {
#ifdef NX_SQL
    if (pos < branch_limit) _exit(2);
    return pos-branch_limit;
#else
    return pos;
#endif
}
static int new_nodes, appending;

#ifdef NX_PROFILE
static U opened, resumed, encoded, flushed, synced, prepared, presync, switched;
static U read_time, write_time;
#define MARK(name) (name = nanos())
#else
#define MARK(name) ((void)0)
#endif
#ifdef NX_EMBEDDED_STOP
#define boundary(name) KV_STOP(name)
#elif defined(NX_FAULTS)
#include <signal.h>
static void boundary(const char *name) {
    const char *point = getenv("NX_BULK_KILL");
    if (point && !strcmp(point,name)) {
        // A worker can return from kill before the signal takes effect.
        // Do not issue another write across a fault-injection boundary.
        if (kill(getpid(),SIGKILL)) _exit(7);
        for (;;) pause();
    }
}
#else
#define boundary(name) ((void)0)
#endif

static void discard(void) {
    if (pending) unlink(temp);
    if (new_nodes) unlink(nodes);
}
#include "src/engine/transaction/sync-order.h"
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

// The last committed free map is sorted. Retirements are separate so an
// operation can never overwrite something reachable from its starting root.
enum { FOOT=52, ENTRY=16, PREFIX=HEAD+FOOT, MAX_EXTENT=66048 };
static int recycling, pinned, wal_enabled, managed_wal, compact_wal;
static U durable_seq;
static int article_index, article_input, article_selective;
static void cache_forget(U pos);
static U committed, reclaimed, retired, free_bytes, added;
static U ready_at, flushed_at, synced_at, head_at, before_at, renamed_at, done_at;
static unsigned char footer_bytes[FOOT];
struct extent { U pos, len; };
static struct extent *holes;
static size_t count, capacity, original, cursor;
static U minimum = 32768;
enum { GROUP = 65536 };
static unsigned char grouped[GROUP];
static U group_at, group_used, slack;
static size_t group_cursor;
static int group_enabled;
static unsigned char run[CHUNK];
static U run_at, used;
#include "src/engine/storage/latency.h"

static void remember(U pos, U len, U limit) {
    if (!len || pos > limit || len > limit-pos) exit(2);
    if (count == capacity) {
        if (capacity >= (1u<<26)) exit(6);
        capacity = capacity ? 2*capacity : 256;
        struct extent *next = realloc(holes, capacity*sizeof(*holes));
        if (!next) exit(7);
        holes = next;
    }
    holes[count++] = (struct extent){pos,len};
    free_bytes += len;
    if (free_bytes > size && free_bytes > committed) exit(2);
}

void bk_retire(U pos, U len) {
    if (!recycling) return;
    if (managed_wal) cache_forget(pos);
    remember(pos,len,committed);
    retired += len;
}
void bk_minimum(U bytes) {
    minimum = bytes;
    group_enabled = minimum > 1;
}

// Pack frequently replaced branches together. Mixing their lifetimes with
// payloads or leaves would leave many tiny holes between live neighbours.
static void flush_group(void) {
    if (!group_used) return;
    DATA_IO(pwrite(fileno(sink),grouped,group_used,(off_t)group_at) != (ssize_t)group_used, 1);
    if (group_used < GROUP) {
        remember(group_at+group_used,GROUP-group_used,size);
        slack += GROUP-group_used;
    }
    group_used = 0;
}
static U group_write(const unsigned char *data, U reserve) {
    if (reserve > GROUP) exit(2);
    if (group_used+reserve > GROUP) flush_group();
    if (!group_used) {
        while (group_cursor < original && holes[group_cursor].len < GROUP) group_cursor++;
        if (!pinned && group_cursor < original) {
            struct extent *e = &holes[group_cursor];
            group_at = e->pos;
            e->pos += GROUP;
            e->len -= GROUP;
            free_bytes -= GROUP;
            reclaimed += GROUP;
        } else {
            group_at = size;
            size += GROUP;
            added += GROUP;
            DATA_IO(fseeko(sink,(off_t)size,SEEK_SET), 0);
        }
    }
    U pos = group_at + group_used;
    memcpy(grouped+group_used,data,reserve);
    group_used += reserve;
    return pos;
}

static void flush_run(void) {
    if (used) DATA_IO(pwrite(fileno(sink),run,used,(off_t)run_at) != (ssize_t)used, 1);
    used = 0;
}

// Only start a new run if enough free space is contiguous. A short
// remainder can still be filled while the same run is open.
static U allocate(const unsigned char *data, U reserve) {
#ifdef NX_REUSE_ALL
    // Diagnostic build only. Keep grouping and publication identical.
    minimum = 1;
#endif
    while (cursor < original && !pinned) {
        struct extent *e = &holes[cursor];
        if (e->len < reserve || (e->len < minimum && (!used || run_at+used != e->pos))) {
            cursor++;
            continue;
        }
        if (run_at+used != e->pos || used+reserve > CHUNK) flush_run();
        if (!used) run_at = e->pos;
        U pos = e->pos;
        memcpy(run+used,data,reserve);
        used += reserve;
        e->pos += reserve;
        e->len -= reserve;
        free_bytes -= reserve;
        reclaimed += reserve;
        return pos;
    }
    DATA_IO(fwrite(data,1,reserve,sink) != reserve, 0);
    U pos = size;
    size += reserve;
    added += reserve;
    return pos;
}

static void load_extents(int h, const unsigned char *b, U total, int writable, U offset) {
    U extra = b[3]=='3' ? 8 : 0;
    if (total < PREFIX+extra || (total-PREFIX-extra)%ENTRY ||
        total > PREFIX+extra+ENTRY*(1ULL<<26)) exit(2);
    U n = total-HEAD;
    unsigned char *p = malloc(n);
    if (!p) exit(7);
    if (node_pread(h,p,n,offset+HEAD) != (ssize_t)n ||
        unpack(b+28,4) != crc32(crc32(0,b,28),p,(uInt)n)) exit(2);
    memcpy(footer_bytes,p,FOOT);
    if (extra) {
        durable_seq = unpack(p+FOOT,8);
        if (!durable_seq) exit(2);
    }
    if (writable || managed_wal) {
        U end_pos=0;
        for (U i=FOOT+extra; i<n; i+=ENTRY) {
            U pos = unpack(p+i,8);
            U len = unpack(p+i+8,8);
            if ((i>FOOT+extra && end_pos>=pos) || !len || pos>committed || len>committed-pos) exit(2);
            end_pos=pos+len;
            if (writable) remember(pos,len,committed);
        }
        original = count;
    }
    free(p);
}

static int by_position(const void *a, const void *b) {
    U x = ((const struct extent *)a)->pos, y = ((const struct extent *)b)->pos;
    return (x>y)-(x<y);
}

static unsigned char *encode_extents(U seq, U *bytes) {
    TRACE(lat.map_merge = nanos());
    // Merge the already sorted residual ranges with only this batch's
    // retirements. Overlap means the map or the tree was inconsistent.
    if (count > original) qsort(holes+original,count-original,sizeof(*holes),by_position);
    U prefix = PREFIX+(seq ? 8 : 0);
    unsigned char *p = malloc(prefix+count*ENTRY);
    if (!p) exit(7);
    memcpy(p,article_index ? (seq ? "NXA3" : "NXA2") : (seq ? "NXH3" : "NXH2"),4);
#ifdef NX_SQL
    if (branch_peer>=0) p[2]='B'; // Never mount a suffix as a standalone tree.
#endif
    if (seq) pack(p+PREFIX,8,seq);
    pack(p+4,8,token);
    pack(p+12,8,size);
    pack(p+20,8,~size);
    memcpy(p+HEAD,footer_bytes,FOOT);
    U at = prefix, start_pos = 0, limit = 0;
    for (size_t i=0,j=original; i<original || j<count;) {
        struct extent e = (j == count || (i<original && holes[i].pos<holes[j].pos))
                          ? holes[i++] : holes[j++];
        if (!e.len) continue;
        if (e.pos < limit) exit(2);
        if (limit && e.pos != limit) {
            pack(p+at,8,start_pos);
            pack(p+at+8,8,limit-start_pos);
            at += ENTRY;
        }
        if (!limit || e.pos != limit) start_pos = e.pos;
        limit = e.pos + e.len;
    }
    if (limit) {
        pack(p+at,8,start_pos);
        pack(p+at+8,8,limit-start_pos);
        at += ENTRY;
    }
    pack(p+28,4,crc32(crc32(0,p,28),p+HEAD,(uInt)(at-HEAD)));
    TRACE(lat.map_merge = nanos()-lat.map_merge);
    *bytes = at;
    return p;
}

static int save_extents(int fd) {
    U at;
    unsigned char *p = encode_extents(0,&at);
    TRACE(lat.map_write = nanos());
    int err = write(fd,p,at) != (ssize_t)at;
    TRACE(lat.map_write = nanos()-lat.map_write);
    free(p);
    head_bytes = at;
    return err;
}

typedef struct { U start, used, calls, largest, slept, longest, at, pos, bytes; } Pacer;
static void write_paced(Pacer *p, int fd, const unsigned char *data, U n, U pos);
#include "src/engine/transaction/paired-head.h"
#ifndef NX_SQL
#include "src/engine/transaction/kv-head.h"
#endif

// Pin both the file descriptor and its committed length. Replacement may
// unlink an old name between opens. Retry only if the descriptor changed.
static int snapshot(int writable) {
    for (;;) {
        int h = open("tree.nxb", O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (h < 0) return 7;
        struct stat st;
        if (fstat(h, &st) || !S_ISREG(st.st_mode)) { close(h); return 7; }
        unsigned char b[HEAD];
        if (node_pread(h,b,HEAD,0) != HEAD) { close(h); return 2; }
#ifdef NX_SQL
        int branch = branch_peer>=0;
        if (branch && (memcmp(b,"NXB",3) || (b[3]!='2' && b[3]!='3') ||
                       unpack(b+4,8)!=branch_token || unpack(b+12,8)<branch_limit ||
                       unpack(b+12,8)-branch_limit>branch_budget)) { close(h); return 2; }
#else
        const int branch = 0;
#endif
        if (st.st_size >= 72 && !memcmp(b,"NXP1",4)) {
            // Original single-file snapshot, read as-is. Only its first
            // append needs a private clone to migrate to the new layout.
            store = h;
            size = st.st_size;
            return 0;
        }
        U offset = 0, total = st.st_size;
        if (!memcmp(b,"NXD1",4)) {
            if (!writable || !managed_wal) { close(h); return 2; }
            offset = select_pair(h,&st,b,&total);
        }
#ifndef NX_SQL
        if (!memcmp(b,"NXK1",4)) {
            if (!writable || !managed_wal || !kv_head.enabled) { close(h); return 2; }
            offset = select_kv_head(h,&st,b,&total);
        }
#endif
        U limit = unpack(b+12,8);
        article_index = !memcmp(b,"NXA2",4) || !memcmp(b,"NXA3",4);
        if (article_index && !managed_wal) { article_index = 0; close(h); return 2; }
        int managed = branch || article_index || !memcmp(b,"NXH2",4) || (managed_wal && !memcmp(b,"NXH3",4));
        if ((!managed && (total != HEAD || memcmp(b,"NXH1",4) ||
             unpack(b+28,4) != crc32(0,b,28) || limit < 72)) ||
            limit > INT64_MAX-FOOT || unpack(b+20,8) != ~limit) {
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
        if (managed) {
            // Lock before re-checking the publication. A reader that paused
            // between opening the head and pinning its data must retry.
            if (!writable) {
                if (flock(store,LOCK_SH|(managed_wal ? LOCK_NB : 0))) {
                    int rc=errno==EWOULDBLOCK ? 9 : 7;
                    close(h);
                    return rc;
                }
                struct stat current;
                if (lstat("tree.nxb",&current)) { close(h); return 7; }
                if (current.st_ino != st.st_ino) {
                    close(store);
                    store = -1;
                    close(h);
                    continue;
                }
            } else {
                // Only readers older than this snapshot can need its free
                // extents. New readers can proceed during the whole edit.
                if (flock(store,LOCK_EX|LOCK_NB)) {
                    if (errno != EWOULDBLOCK) { close(h); return 7; }
                    pinned = 1;
                } else if (flock(store,LOCK_UN)) { close(h); return 7; }
            }
            committed = limit;
            TRACE(lat.load_start = nanos());
            load_extents(h,b,total,writable,offset);
#ifdef NX_EMBEDDED
            kv_head.seq=durable_seq;
#endif
            TRACE(lat.map_time = nanos()-lat.load_start);
            // For the diagnostic control, still load, retire and publish
            // ranges. Only the allocation cursors skip the old free list.
            TRACE(if (getenv("NX_LATENCY_APPEND")) cursor = group_cursor = original);
            recycling = 1;
        }
        close(h);
        if (fstat(store,&st) || !S_ISREG(st.st_mode)) return 7;
        if ((U)st.st_size < file_offset(limit)) return 2;
        if (branch) pinned=1; // TX_APPEND on every commit, even after a reopen.
        size = limit;
        head_bytes = total;
        return 0;
    }
}

#ifdef __linux__
#include "src/platform/linux/clone.h"
#else
#include "src/platform/darwin/clone.h"
#endif

static int create_nodes(int legacy) {
#ifdef NX_EMBEDDED
    if (call.initial_token) token=call.initial_token;
    else
#endif
    arc4random_buf(&token, sizeof(token));
    data_name();
    if (legacy) {
        return clone_nodes();
    }
    int fd = open(nodes,O_RDWR|O_CREAT|O_EXCL|O_CLOEXEC,0600);
    if (fd >= 0) new_nodes = 1;
    return fd;
}

// A WAL tree can have a newer root than the last on-disk checkpoint.
static int has_log(void) {
    struct stat st;
    return !lstat("wal.d",&st) || errno != ENOENT;
}

U bk_open(U mode) {
#ifdef NX_EMBEDDED
    if (call.image) return transient_open();
#endif
    start = nanos();
    TRACE(lat.start_cpu = thread_cpu());
    if (mode == 3 || mode == 4) {
        if (has_log()) return 9;
        int err = snapshot(0);
        if (err) return err;
        if (setvbuf(stdout, (char *)output, _IOFBF, CHUNK)) return 7;
        return 0;
    }
    dir = open(".", O_RDONLY|O_DIRECTORY|O_CLOEXEC);
    if (dir < 0) return 7;
    if (flock(dir, LOCK_EX|LOCK_NB)) return errno == EWOULDBLOCK ? 9 : 7;
    struct stat st;
    if (has_log()) return 9;
    if (lstat("tree.nxb", &st) == 0) {
        if (mode == 1 || !S_ISREG(st.st_mode)) return 10;
    } else if (errno != ENOENT || mode != 1) return 7;
#ifndef NX_EMBEDDED
    if (atexit(discard)) return 7;
#endif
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
            recycling = 0;
            head_bytes = committed = size = 0;
        }
        fd = create_nodes(0);
    }
    if (fd < 0) return 7;
    sink = fdopen(fd, "r+b");
    if (!sink || setvbuf(sink, (char *)output, _IOFBF, CHUNK)) return 7;
    MARK(opened);
    TRACE(lat.opened = nanos());
    return 0;
}

void bk_managed(void) { recycling = 1; }
U bk_reuse(void) { return recycling; }
U bk_size(void) { return recycling ? committed+FOOT : size; }
U bk_resume(void) {
    if (wal_enabled) return 0;
    TRACE(lat.resume_start = nanos());
    // Edits continue to pread old pages while appending new ones.
    if (!sink || store < 0) return 7;
    // Only an aborted append can leave an uncommitted suffix.
    int fd = fileno(sink);
    struct stat st;
    if (fstat(fd,&st) || (U)st.st_size < size) return 7;
    if ((U)st.st_size > size && ftruncate(fd,(off_t)size)) return 7;
    if (fseeko(sink,(off_t)size,SEEK_SET)) return 7;
    // A process may have died after the last rename but before the
    // directory sync. Persist that choice before overwriting any hole.
    TRACE(lat.dir_cpu = thread_cpu());
    TRACE(lat.dir_start = nanos());
    if (recycling && syncfd(dir)) return 7;
    TRACE(lat.resumed = nanos());
    TRACE(lat.dir_cpu = thread_cpu()-lat.dir_cpu);
    MARK(resumed);
    return 0;
}

#ifdef NX_SQL
static int create_sql_head(void) {
    // Never open or remove a pre-existing entry, including crash debris.
    memcpy(temp,".bulk.sqltmp",sizeof temp);
    int fd=open(temp,O_CREAT|O_EXCL|O_RDWR|O_CLOEXEC,0600);
    if (fd>=0 || errno!=EEXIST) return fd;
    memcpy(temp,".bulk.XXXXXX",sizeof temp);
    return mkstemp(temp);
}
#include "src/engine/transaction/sql-head.h"
#endif

static int publish(U limit, const unsigned char *map, U bytes, Pacer *p) {
#ifdef NX_EMBEDDED_SQL
    // Persistent SQL publishes ordinary NXH3 heads, including during redo.
    if (map) {
        if (bytes<PREFIX+8 || memcmp(map,"NXH3",4) || unpack(map+PREFIX,8)!=kv_head.seq+1) return 7;
        kv_head.seq=unpack(map+PREFIX,8);
    }
#elif defined(NX_EMBEDDED)
    int install_kv=0;
    if (map) {
        if (bytes<PREFIX+8 || memcmp(map,"NXH3",4)) return 7;
        U next=unpack(map+PREFIX,8);
        if (next<=kv_head.seq) return 7;
        // Single-record epochs stay interchangeable with NWR5 until the
        // first multi-record publication. Never downgrade an NXK1 file.
        install_kv=kv_head.stride || next-kv_head.seq>1;
        kv_head.seq=next;
        if (kv_head.stride && bytes+PAIR_TAG<=kv_head.stride)
            return publish_kv_slot(map,bytes,p);
    }
#endif
    if (pair_stride && map && bytes<=pair_stride-PAIR_TAG)
        return publish_pair(map,bytes,p);
    unsigned char b[HEAD] = {'N','X','H','1'};
    pack(b+4,8,token);
    pack(b+12,8,limit);
    pack(b+20,8,~limit);
    pack(b+28,4,crc32(0,b,28));
#ifdef NX_SQL
    int h=take_sql_head();
#else
    memcpy(temp, ".bulk.XXXXXX", sizeof temp);
    int h = mkstemp(temp);
#endif
    if (h < 0) return 7;
    pending = 1;
#if defined(NX_EMBEDDED) && !defined(NX_EMBEDDED_SQL)
    if (install_kv) {
        if (initialize_kv_head(h,map,bytes)) return 7;
    } else
#endif
    if (pair_stride) {
        if (initialize_pair(h,map,bytes)) return 7;
    } else if (map) {
        write_paced(p,h,map,bytes,0);
    } else if (recycling ? save_extents(h) : write(h,b,HEAD) != HEAD) return 7;
    if (HEAD_SYNC(h)) return 7;
#ifdef NX_SQL
    if (!sql_writer_hold(h))
#endif
    if (close(h)) return 7;
    head_at = nanos();
    MARK(prepared);
    boundary("head");
#if defined(NX_SQL) && defined(NX_FAULTS)
    // After WAL and data sync, before replacing the head. A private file
    // may commit several times before the generation under test.
    const char *gate=getenv(branch_peer>=0 ? "NX_PREVIEW_PEAK" : "NX_SQL_PEAK");
    const char *at=getenv("NX_SQL_PEAK_SEQ");
    if (gate && (!at || (map && bytes>=PREFIX+8 && map[3]=='3' &&
                         unpack(map+PREFIX,8)==strtoull(at,NULL,10)))) {
        int f=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);
        if (f<0 || dprintf(f,"%d %d\n",getpid(),getppid())<0 || close(f)) _exit(7);
        for (int i=0;!access(gate,F_OK);++i) {
            if (i>=1000) _exit(7);
            usleep(10000);
        }
    }
#endif
    if ((!recycling || new_nodes) && syncfd(dir)) return 7;
    before_at = nanos();
    MARK(presync);
    boundary("ready");
    if (rename(temp,"tree.nxb")) {
        if (errno != EIO) return 7;
        new_nodes = 0;  // Rename outcome unknown. Never discard possible live data.
        return 8;
    }
    new_nodes = pending = 0;
    if (!recycling) head_bytes = HEAD;
    renamed_at = nanos();
    MARK(switched);
    boundary("renamed");
    if (syncfd(dir)) return 8;
    done_at = nanos();
    boundary("published");
    if (previous[0]) unlink(previous); // old readers already hold their own fd
    return 0;
}

#ifdef NX_EMBEDDED
// In-process sessions have no protocol or server.
#elif defined(NX_SQL)
extern void sql_storage_ready(U token, U seq);
extern void sql_before_log(void);
extern void sql_committed(U token, U seq);
#else
#include "src/protocol/frame.h"
#include "src/platform/common/local-socket.h"
#include "src/server/authentication/keys.h"
#include "src/server/cancellation/interrupt.h"
#include "src/server/connection/transport.h"
#include "src/protocol/article.h"
#include "src/client/connection/cancel.h"
#include "src/client/request/send.h"
#include "src/client/response/receive.h"
#endif
#include "src/engine/wal/tree-wal.h"
#ifdef NX_SQL
#include "src/engine/snapshot/branch.h"
#endif
#if !defined(NX_SQL) && !defined(NX_EMBEDDED)
#include "src/server/response/reply.h"
#endif

U bk_need(U n) {
    if (n > CAP) exit(2);
    if (end-begin < n) {
        memmove(input, input+begin, end-begin);
        end -= begin;
        begin = 0;
        while (end < n) {
#ifdef NX_EMBEDDED
            ssize_t k = wal_enabled ? wal_input(input+end) : 0;
#else
            ssize_t k = wal_enabled ? wal_input(input+end) : read(input_fd, input+end, CHUNK);
#endif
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
#include "src/engine/storage/offsets.h"

// A single temporary stream lets a non-seekable bulk import place its
// entire index after the values. It is neither published nor reused.
void bk_stage(U s, U bytes) {
#ifdef NX_EMBEDDED
    // Initial KV trees are empty. SQL also stages its catalog reference.
    // The request buffer is idle until the first operation on the mount.
    if (bytes>sizeof call.request-call.bytes) exit(2);
    memcpy(call.request+call.bytes,ptr(s,0,bytes),bytes);
    call.bytes+=bytes;
#else
    if (!spool) {
        spool = tmpfile();
        if (!spool || setvbuf(spool, NULL, _IOFBF, CHUNK)) exit(7);
    }
    if (fwrite(ptr(s,0,bytes),1,bytes,spool) != bytes) exit(7);
#endif
}
void bk_replay(void) {
#ifdef NX_EMBEDDED
    if (call.bytes<2 || call.bytes>sizeof input ||
        unpack(call.request+call.bytes-2,2)!=65535) exit(2);
    begin=0;
    end=call.bytes;
    memcpy(input,call.request,end);
#else
    if (!spool || fflush(spool) || fseeko(spool,0,SEEK_SET)) exit(7);
    input_fd = fileno(spool);
    begin = end = 0;
#endif
}
U bk_get(U s, U p, U n) {
    unsigned char *a = ptr(s, p, n);
#ifdef NX_SQL
    // Constant widths let the compiler fold big-endian loads, even when
    // the slot offset is unaligned. Check the complete span once above.
    if (n==4) return unpack(a,4);
    if (n==1) return *a;
    if (n==8) return (unpack(a,4)<<32)|unpack(a+4,4);
    if (n==2) return unpack(a,2);
#endif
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
    const unsigned char *x=ptr(left,a,n);
    const unsigned char *y=ptr(right,b,n);
#ifdef NX_SQL
    // Both complete spans were checked above. For 9..15 bytes the
    // overlapping bytes of the last word have already compared equal.
    if (n>=8 && n<=16) {
        int first=memcmp(x,y,8);
        if (first || n==8) return first;
        return memcmp(x+(n-8),y+(n-8),8);
    }
#endif
    return memcmp(x,y,n);
}
#include "src/engine/index/index.h"
#include "src/engine/update/directory.h"
// Caller includes the final four checksum bytes in each on-disk length.
U bk_extent(U s, U bytes, U reserve, U together) {
    if (!s || bytes < 4 || reserve < bytes || reserve > MAX_EXTENT) exit(2);
    unsigned char *data = ptr(s,0,bytes);
#ifdef NX_FAULTS
    if (article_index && s>=19 && s<=34) verify_directory(s,data,bytes,together);
#endif
    bk_set(s,bytes-4,4,crc32(0,data,(uInt)bytes-4));
#ifdef NX_PROFILE
    U t = nanos();
#endif
    if (recycling && s == 2) {
        if (bytes != FOOT) exit(2);
        memcpy(footer_bytes,data,FOOT);
        return size;
    }
    if (reserve > bytes) memset(ptr(s,bytes,reserve-bytes),0,reserve-bytes);
    if (wal_enabled) return wal_stage(data,reserve,together);
    U pos = together && group_enabled ? group_write(data,reserve) : allocate(data,reserve);
#ifdef NX_PROFILE
    write_time += nanos()-t;
#endif
    return pos;
}
U bk_write(U s, U bytes) { return bk_extent(s,bytes,bytes,0); }
static void fetch_file(unsigned char *data, U offset, U bytes) {
#ifdef NX_EMBEDDED
    if (call.image) { transient_fetch(data,offset,bytes); return; }
#endif
#ifdef NX_SQL
    // A sequential prefetch can straddle the fork point.
    if (offset<branch_limit) {
        U n = bytes<branch_limit-offset ? bytes : branch_limit-offset;
        branch_fetch(data,offset,n);
        offset += n;
        bytes -= n;
        data += n;
        if (!bytes) return;
    }
    offset = file_offset(offset);
#endif
    int measure = wal_enabled && bytes;
#ifdef NX_SQL
    if (session==TX_VIEW && mode==4) measure=0;
#endif
    U t = measure ? wal_clock() : 0;
    for (U p=0; p<bytes;) {
        ssize_t n = node_pread(store, data+p, bytes-p, (off_t)(offset+p));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) exit(7);
        if (!n) exit(2);
        p += n;
    }
    if (t) {
        U ns = wal_clock()-t;
        times.fetch += ns;
        trace_read(t,ns,offset,bytes);
    }
}
static void fetch(unsigned char *data, U offset, U bytes) {
    if (wal_enabled) wal_fetch(data,offset,bytes);
    else fetch_file(data,offset,bytes);
}
#if defined(NX_SQL) || defined(NX_EMBEDDED_SQL)
// A short SQL range need not pull in the rest of a large tree. Include
// the requested value even when it is larger than the read-ahead window.
static U sql_window(U remaining, U bytes) {
    U span = bytes > 8192 ? bytes : 8192;
    return span < remaining ? span : remaining;
}
#endif
#ifdef NX_SQL
static int leaf_view(void);
// Final ranges, chained points and index reads on a revalidated view use the node
// pool for value pages. This worker cannot change generation. Align to
// NODE so different lower bounds can share a page. Never read past the
// snapshot, or across a page for a split value. The caller checks its CRC.
static int sql_value_page(U offset,U bytes,U limit) {
    static U owner, generation;
    static int bound;
    // A secondary equality may match many keys. Probe only its first
    // empty payload (CRC included), then keep ordinary sequential reads.
    int point=follow_interval==VIEW_CHAIN || final_read==VIEW_CHAIN ||
        (follow_interval==VIEW_FOLLOW && bytes==4 && !next_read) ||
        final_read==VIEW_LAST_INDEX_ROW;
    if (!bytes || offset>=limit || (!point && final_read!=VIEW_LAST_RANGE) || !leaf_view()) return 0;
    U pos=offset-offset%NODE;
    U n=limit-pos<NODE ? limit-pos : NODE;
    if (bytes>n-(offset-pos)) return 0;
    if (!bound) { owner=token; generation=seq; bound=1; }
    if (owner!=token || generation!=seq) return 0;
    if (point) {
        // Don't turn a one-off lookup into an 8 KiB read. Record just
        // the page number on a first miss. Collisions cost only a miss.
        // Eight adjacent pages share one position tag. The per-page
        // bits only select probe versus fill; no data is read by tag.
        static U recent[32];
        U page=pos/NODE,group=page/8,bit=1ULL<<(page%8);
        U *seen=recent+group%32;
        if ((*seen>>8)!=group) *seen=group<<8;
        const unsigned char *src=sequential;
        int probe=(*seen&bit)==0;
        *seen|=bit;
        if (!cache_page(sequential,pos,n,probe,&src)) return 0;
        // A point needs only the value and CRC, even on a cache hit.
        memmove(sequential,src+(offset-pos),bytes);
        window=offset;
        available=bytes;
        return 1;
    }
    int probe=!next_read || offset!=next_read;
    if (!cache_page(sequential,pos,n,probe,NULL)) return 0;
    window=pos;
    available=n;
    return 1;
}
#endif
// Keep the logical slot for cache, read-ahead and CRC selection even
// when a value is read straight into the pending COPY output.
static U read_into(U s, U offset, U bytes, U dst, U at) {
    TRACE(if (lat.resumed && !lat.first_node) lat.first_node = nanos());
    if (recycling && s == 2 && offset == committed && bytes == FOOT) {
        memcpy(ptr(s,0,FOOT),footer_bytes,FOOT);
        ++reads;
        transferred += FOOT;
        return unpack(footer_bytes+FOOT-4,4) == crc32(0,footer_bytes,FOOT-4);
    }
    U limit = recycling ? committed : size;
    if (!s || bytes < 4 || offset > limit || bytes > limit-offset) return 0;
    unsigned char *data = ptr(dst,at,bytes);
#ifdef NX_PROFILE
    U t = nanos();
#endif
    TRACE(lat.load_start = nanos());
#ifdef NX_EMBEDDED
    if (s==36 && call.value_mode && mode==4 && !recovering && bytes<=VALUE_BLOCK) {
        range_value(data,offset,bytes);
    } else
#endif
    // Only read ahead after consecutive payload requests. A random
    // lookup does not need the whole window. Never exceed the snapshot.
    if (s == 36) {
        if (offset < window || offset+bytes > window+available) {
            int ready=0;
#ifdef NX_SQL
            ready=sql_value_page(offset,bytes,limit);
#endif
            int sequential_read=next_read && offset==next_read;
#ifdef NX_SQL
            // Two unrelated point lookups can be physically adjacent.
            // Only an actual range may start a new read-ahead window.
            if (final_read==VIEW_LAST_POINT || final_read==VIEW_LAST_INDEX_ROW ||
                follow_interval==VIEW_CHAIN || final_read==VIEW_CHAIN) sequential_read=0;
#endif
            if (!ready && !(article_selective && mode==5) && sequential_read) {
                window = offset;
                available = size-offset < CHUNK ? size-offset : CHUNK;
#ifdef NX_SQL
                if (mode==4 && session==TX_VIEW && !recovering && sql_view_buffer())
                    available = sql_window(available,bytes);
#elif defined(NX_EMBEDDED_SQL)
                // One window holds 15 rows of up to 533 bytes including CRC.
                if (mode==4 && !call.image && !recovering)
                    available = sql_window(available,bytes);
#endif
                fetch(sequential,window,available);
            }
        }
        if (offset >= window && offset+bytes <= window+available)
            memcpy(data,sequential+(offset-window),bytes);
        else fetch(data,offset,bytes);
        next_read = offset+bytes;
    } else if (wal_enabled && s>=3 && s<=18) {
        cache_read(data,offset,bytes);
    } else fetch(data,offset,bytes);
    TRACE(lat.reads_ns += nanos()-lat.load_start);
#ifdef NX_PROFILE
    if (resumed) read_time += nanos()-t;
#endif
    ++reads;
    transferred += bytes;
#ifdef NX_SQL
    if (s==36) return unpack(data+bytes-4,4)==value_crc(data,(uInt)bytes-4);
#endif
    return unpack(data+bytes-4,4) == crc32(0,data,(uInt)bytes-4);
}
U bk_read(U s, U offset, U bytes) {
    return read_into(s,offset,bytes,s,0);
}
U bk_read_output(U offset, U bytes, U at) {
    return read_into(36,offset,bytes,37,at);
}
#include "src/engine/wal/wal-points.h"
#include "src/engine/select/leaf-buffer.h"
#ifdef NX_SQL
// Let the session start decoding before a small final scan finishes.
// Realign at the first ordinary block so the 1 MiB error boundary stays
// fixed. Neither the COPY terminator nor the release marker is synthesized.
static void first_range_block(FILE *stream,const unsigned char *p,size_t n) {
    size_t block=sql_view_buffer();
    while (n && range_prefix<block) {
        size_t end=range_prefix<2048 && block>2048 ? 2048 : block;
        size_t left=end-range_prefix;
        size_t part=n<left ? n : left;
        if (fwrite(p,1,part,stream)!=part) exit(7);
        range_prefix+=part;
        if (range_prefix==end && fflush(stream)) exit(7);
        p+=part;
        n-=part;
    }
    if (n && fwrite(p,1,n,stream)!=n) exit(7);
}
#endif
void bk_out(U s, U at, U n) {
    if (comparing) { compare_output(ptr(s,at,n),n); return; }
#ifdef NX_SQL
    if (point_output) {
        if (queued) exit(2);
        if (n<=VIEW_POINT_CAP-point_used) {
            memcpy(point_output+point_used,ptr(s,at,n),n);
            point_used+=n;
            return;
        }
        if (fwrite(point_output,1,point_used,stdout)!=point_used) exit(7);
        point_output=NULL;
    }
    if (follow_interval==VIEW_CHAIN) capture_slice(ptr(s,at,n),n);
    if (final_read==VIEW_LAST_RANGE) {
        if (queued) range_prefix=sql_view_buffer();
        if (range_prefix<sql_view_buffer()) {
            first_range_block(stdout,ptr(s,at,n),n);
            return;
        }
    }
#endif
    if (queued) flush_points();
#ifdef NX_EMBEDDED
    embedded_output(ptr(s,at,n),n);
#else
    if (fwrite(ptr(s,at,n),1,n,stdout) != n) exit(7);
#endif
}
U bk_end(U rows, U height, U leaves, U blocks) {
#ifdef NX_EMBEDDED
    if (call.creating) return transient_prepare();
#endif
    if (wal_enabled) return wal_end(rows,height);
    if (sink) {
        if (store >= 0 && close(store)) return 7;
        ready_at = nanos();
        TRACE(lat.before_end_cpu = thread_cpu());
        MARK(encoded);
        flush_group();
        TRACE(lat.group_end = nanos());
        flush_run();
        TRACE(lat.run_end = nanos());
        if (fflush(sink)) return 7;
        TRACE(lat.buffer_end = nanos());
        if (group_enabled && ftruncate(fileno(sink),(off_t)size)) return 7;
        flushed_at = nanos();
        MARK(flushed);
        boundary("written");
        if (DATA_SYNC(fileno(sink)) || fclose(sink)) return 7;
        synced_at = nanos();
        MARK(synced);
        boundary("data");
        int err = publish(size,NULL,0,NULL);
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
    U elapsed = nanos()-start;
    TRACE(if (lat.first_node && recycling) trace_edit(start+elapsed));
    fprintf(stderr,"{\"reused\":%llu,\"retired\":%llu,\"free_bytes\":%llu,\"added\":%llu,"
            "\"slack\":%llu,\"pinned\":%d,\"commit_ns\":[%llu,%llu,%llu,%llu,%llu,%llu],",
            (unsigned long long)reclaimed,(unsigned long long)retired,
            (unsigned long long)free_bytes,(unsigned long long)added,(unsigned long long)slack,pinned,
            (unsigned long long)(flushed_at-ready_at),(unsigned long long)(synced_at-flushed_at),
            (unsigned long long)(head_at-synced_at),(unsigned long long)(before_at-head_at),
            (unsigned long long)(renamed_at-before_at),(unsigned long long)(done_at-renamed_at));
    fprintf(stderr,"" PROFILE_FIELDS "\"ns\":%llu,\"rows\":%llu,\"levels\":%llu,\"leaves\":%llu,"
            "\"blocks\":%llu,\"bytes\":%llu,\"head_bytes\":%llu,\"reads\":%llu,\"read_bytes\":%llu}\n",
            PROFILE_ARGS (unsigned long long)elapsed, (unsigned long long)rows,
            (unsigned long long)height, (unsigned long long)leaves,
            (unsigned long long)blocks, (unsigned long long)(size+head_bytes), (unsigned long long)head_bytes,
            (unsigned long long)reads, (unsigned long long)transferred);
    return 0;
}
#if !defined(NX_SQL) && !defined(NX_EMBEDDED)
#include "examples/articles/output.h"
#endif
