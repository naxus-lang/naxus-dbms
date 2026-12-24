// Single owner of an NXH1 tree. Each durable record contains the original
// COPY stream, not a second implementation of index routing or node splits.
// One immutable generation can be written back while its successor grows.
#include <pthread.h>
enum { RECORD=48, CUT=32*CHUNK, ARENA=128*CHUNK, WIRE=BATCH_BYTES+21 };
typedef struct {
    int fd;
    unsigned char *bytes;
    U base, length, log_bytes;
} Generation;
static Generation generations[2], *active, *frozen;
static unsigned char wire[WIRE];
static U length, consumed, mode, before, expected_end, expected_crc;
static U replayed, log_pos, last_end, replay_start;
static int recovering, second;
static pthread_t worker;
static struct {
    U start, cpu, input, fetch, longest, calls, join, launch, append, sync;
} times;

static U wal_clock(void) { return clock_gettime_nsec_np(CLOCK_UPTIME_RAW); }
static U wal_cpu(void) { return clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID); }
static void wal_read_time(U ns) {
    ++times.calls;
    times.fetch += ns;
    if (ns > times.longest) times.longest = ns;
}

static void read_at(int fd, unsigned char *p, U n, U at) {
    while (n) {
        ssize_t k = pread(fd,p,n,at);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) exit(7);
        p += k;
        n -= k;
        at += k;
    }
}
static void write_at(int fd, const unsigned char *p, U n, U at) {
    while (n) {
        ssize_t k = pwrite(fd,p,n,at);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) _exit(7);
        p += k;
        n -= k;
        at += k;
    }
}

static ssize_t wal_input(unsigned char *p) {
    U n = length-consumed;
    if (n > CHUNK) n = CHUNK;
    memcpy(p,wire+consumed,n);
    consumed += n;
    return n;
}

static U wal_stage(const unsigned char *data, U n) {
    if (n > ARENA-active->length || size > INT64_MAX-n) exit(6);
    U pos = size;
    memcpy(active->bytes+active->length,data,n);
    active->length += n;
    size += n;
    return pos;
}

// A payload prefetch may straddle both cuts. Peel off the two in-memory
// suffixes and leave fetch() just the prefix to read from the node file.
static U copy_suffix(Generation *g, unsigned char *p, U pos, U n) {
    if (!g || pos+n <= g->base) return n;
    if (pos+n > g->base+g->length) exit(2);
    U disk = pos < g->base ? g->base-pos : 0;
    memcpy(p+disk,g->bytes+(pos+disk-g->base),n-disk);
    return disk;
}
static U wal_overlay(unsigned char *p, U pos, U n) {
    n = copy_suffix(active,p,pos,n);
    return n ? copy_suffix(frozen,p,pos,n) : 0;
}

static Generation *other(Generation *g) {
    return g == generations ? generations+1 : generations;
}

// Only this worker publishes a head. No foreground code touches publish's
// scratch state or the frozen log descriptor until pthread_join returns.
static void *write_cut(void *arg) {
    Generation *g = arg;
#ifdef NX_FAULTS
    while (getenv("NX_BULK_HOLD")) usleep(1000);
#endif
    U t = wal_clock();
    write_at(store,g->bytes,g->length,g->base);
    U written = wal_clock();
    boundary("wal-written");
    if (syncfd(store)) _exit(7);
    U synced = wal_clock();
    boundary("wal-data");
    if (publish(g->base+g->length)) _exit(8);
    U published = wal_clock();
    if (ftruncate(g->fd,0) || syncfd(g->fd)) _exit(8);
    boundary("wal-reset");
    U end = wal_clock();
    fprintf(stderr,"{\"cut\":%llu,\"bytes\":%llu,\"start\":%llu,\"end\":%llu,"
            "\"write_ns\":%llu,\"sync_ns\":%llu,\"publish_ns\":%llu,\"reset_ns\":%llu}\n",
            g->base+g->length,g->length,t,end,written-t,synced-written,published-synced,end-published);
    return NULL;
}

static void join_cut(void) {
    if (!frozen) return;
    U t = wal_clock();
    if (pthread_join(worker,NULL)) exit(7);
    times.join += wal_clock()-t;
    frozen->length = frozen->log_bytes = 0;
    frozen = NULL;
}

static void checkpoint(void) {
    join_cut();
    if (!active->length) return;
    U t = wal_clock();
    frozen = active;
    active = other(frozen);
    if (active->length || active->log_bytes) exit(2);
    active->base = size;
    if (pthread_create(&worker,NULL,write_cut,frozen)) exit(7);
    times.launch += wal_clock()-t;
}

static void create_logs(void) {
    char tmp[] = ".wal.XXXXXX";
    if (!mkdtemp(tmp)) exit(7);
    int d = open(tmp,O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (d < 0) exit(7);
    for (int i=0; i<2; ++i) {
        int f = openat(d,i ? "b" : "a",O_CREAT|O_EXCL|O_RDWR,0600);
        if (f < 0 || syncfd(f) || close(f)) exit(7);
    }
    if (syncfd(d) || close(d) || rename(tmp,"wal.d")) exit(7);
}

static U open_log(Generation *g, int d, const char *name) {
    struct stat st;
    g->fd = openat(d,name,O_RDWR|O_NOFOLLOW|O_NONBLOCK);
    if (g->fd < 0 || fstat(g->fd,&st) || !S_ISREG(st.st_mode) || st.st_nlink != 1) exit(7);
    g->bytes = malloc(ARENA);
    if (!g->bytes) exit(7);
    g->log_bytes = st.st_size;
    if (g->log_bytes < RECORD) return UINT64_MAX;
    unsigned char h[RECORD];
    read_at(g->fd,h,RECORD,0);
    return unpack(h+16,8);
}

U bk_wal_open(void) {
    replay_start = wal_clock();
    dir = open(".",O_RDONLY|O_DIRECTORY);
    if (dir < 0) return 7;
    if (flock(dir,LOCK_EX|LOCK_NB)) return errno == EWOULDBLOCK ? 9 : 7;
    int err = snapshot(1);
    if (err) return err;
    if (head_bytes != HEAD || recycling) return 2;
    unsigned char footer[FOOT];
    read_at(store,footer,FOOT,size-FOOT);
    if (unpack(footer+4,4) != 2 || unpack(footer+48,4) != crc32(0,footer,48)) return 2;
    if (!has_log()) create_logs();
    // A crash may have left a renamed head or a partially written suffix.
    // Persist the choice before discarding either log or any trailing bytes.
    if (syncfd(dir)) return 7;
    int d = open("wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (d < 0) return 7;
    U a = open_log(generations,d,"a"), b = open_log(generations+1,d,"b");
    if (close(d) || ftruncate(store,size)) return 7;
    active = a <= b ? generations : generations+1;
    active->base = size;
    if (setvbuf(stdout,(char *)output,_IOFBF,CHUNK)) return 7;
    recovering = wal_enabled = 1;
    return 0;
}

static U next_record(void) {
    unsigned char h[RECORD];
    while (active->log_bytes-log_pos >= RECORD) {
        read_at(active->fd,h,RECORD,log_pos);
        mode = unpack(h+4,4);
        before = unpack(h+16,8);
        expected_end = unpack(h+24,8);
        length = unpack(h+32,4);
        expected_crc = unpack(h+40,4);
        if (memcmp(h,"NWL1",4) || unpack(h+44,4) != crc32(0,h,44) ||
            unpack(h+8,8) != token || mode < 6 || mode > 8 || length > WIRE ||
            length < 21 || expected_end <= before || expected_end-before > ARENA ||
            (last_end && last_end != before)) exit(2);
        if (active->log_bytes-log_pos-RECORD < length) break;
        read_at(active->fd,wire,length,log_pos+RECORD);
        if (unpack(h+36,4) != crc32(0,wire,(uInt)length)) exit(2);
        log_pos += RECORD+length;
        last_end = expected_end;
        if (expected_end <= active->base) continue;
        if (before != size) exit(2);
        return mode;
    }
    // Discard a torn last record or an already-published generation.
    if (!active->length && log_pos && last_end != size) exit(2);
    if (!active->length) log_pos = 0;
    if (log_pos != active->log_bytes) {
        if (ftruncate(active->fd,log_pos) || syncfd(active->fd)) exit(7);
        active->log_bytes = log_pos;
    }
    return 0;
}

static void log_edit(U delta_crc) {
    unsigned char h[RECORD] = {'N','W','L','1'};
    pack(h+4,4,mode);
    pack(h+8,8,token);
    pack(h+16,8,before);
    pack(h+24,8,size);
    pack(h+32,4,length);
    pack(h+36,4,crc32(0,wire,(uInt)length));
    pack(h+40,4,delta_crc);
    pack(h+44,4,crc32(0,h,44));
    U t = wal_clock();
    write_at(active->fd,h,RECORD,active->log_bytes);
#ifdef NX_FAULTS
    write_at(active->fd,wire,length/2,active->log_bytes+RECORD);
    boundary("wal-half");
#endif
    write_at(active->fd,wire,length,active->log_bytes+RECORD);
    active->log_bytes += RECORD+length;
    U written = wal_clock();
    if (syncfd(active->fd)) exit(8);
    times.sync = wal_clock()-written;
    times.append = written-t;
    boundary("wal-sync");
}

// Replies and completed background jobs are separate JSON lines. Binary
// COPY results use stdout. Never send a success reply during recovery.
static U wal_end(U rows, U height) {
    if (mode >= 6 && mode <= 8) {
        if (size <= before) return 2;
        U crc = crc32(0,active->bytes+(before-active->base),(uInt)(size-before));
        if (recovering) {
            if (size != expected_end || crc != expected_crc) return 2;
            ++replayed;
            return 0;
        }
        log_edit(crc);
        int cut = active->length >= CUT || active->log_bytes >= CUT;
#ifdef NX_FAULTS
        if (!frozen && getenv("NX_BULK_HOLD")) cut = 1;
#endif
        if (cut) checkpoint();
    } else if (fflush(stdout)) return 7;
    U stop = wal_clock(), cpu = wal_cpu()-times.cpu;
    fprintf(stderr,"{\"mode\":%llu,\"rows\":%llu,\"levels\":%llu,\"start\":%llu,\"ns\":%llu,"
            "\"cpu_ns\":%llu,\"input_ns\":%llu,\"read_ns\":%llu,\"max_read_ns\":%llu,"
            "\"preads\":%llu,\"reads\":%llu,\"append_ns\":%llu,\"sync_ns\":%llu,"
            "\"join_ns\":%llu,\"launch_ns\":%llu,\"growth\":%llu,\"wal_bytes\":%llu,"
            "\"size\":%llu,\"pending\":%llu}\n",mode,rows,height,times.start,stop-times.start,
            cpu,times.input,times.fetch,times.longest,times.calls,reads,times.append,times.sync,
            times.join,times.launch,size-before,mode>=6 && mode<=8 ? length+RECORD : 0,
            size,active->length);
    return 0;
}

static void reset_command(void) {
    begin = end = consumed = reads = transferred = window = available = next_read = 0;
    memset(pages[1],0,4);
    memset(&times,0,sizeof times);
}

// Commands 4,6,7,8 consume the private file "batch" (same COPY input as
// PostgreSQL). 3 streams the entire tree, 9 requests a durable checkpoint.
U bk_wal_next(void) {
    for (;;) {
        reset_command();
        if (recovering) {
            if (next_record()) return mode;
            if (!second && other(active)->log_bytes) {
                second = 1;
                if (active->length) {
                    // Keep recovery bounded to the same two arenas even
                    // after a crash with both segments containing edits.
                    Generation *old = active;
                    write_cut(old);
                    old->length = old->log_bytes = 0;
                }
                active = other(active);
                active->base = size;
                log_pos = 0;
                continue;
            }
            if (active->log_bytes && syncfd(active->fd)) exit(7);
            if (active->length >= CUT || active->log_bytes >= CUT) {
                checkpoint();
                join_cut();
            }
            recovering = 0;
            fprintf(stderr,"{\"ready\":%llu,\"replayed\":%llu,\"size\":%llu}\n",
                    wal_clock()-replay_start,replayed,size);
        }
        unsigned char cmd;
        ssize_t k = read(STDIN_FILENO,&cmd,1);
        if (k < 0 && errno == EINTR) continue;
        if (k < 0) exit(7);
        if (!k) {
            join_cut();
            if (close(store) || close(dir)) exit(7);
            for (int i=0; i<2; ++i) {
                if (close(generations[i].fd)) exit(7);
                free(generations[i].bytes);
            }
            return 0;
        }
        times.start = wal_clock();
        times.cpu = wal_cpu();
        mode = cmd;
        before = size;
        if (mode == 9) {
            checkpoint();
            join_cut();
            if (wal_end(0,0)) exit(7);
            continue;
        }
        if (mode == 3) return mode;
        if (mode != 4 && (mode < 6 || mode > 8)) exit(2);
        struct stat st;
        int f = open("batch",O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
        if (f < 0 || fstat(f,&st) || !S_ISREG(st.st_mode) || (U)st.st_size > WIRE) exit(7);
        length = st.st_size;
        read_at(f,wire,length,0);
        if (close(f)) exit(7);
        times.input = wal_clock()-times.start;
        return mode;
    }
}
