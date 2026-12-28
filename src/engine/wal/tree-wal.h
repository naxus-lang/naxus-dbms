// Single owner of an append-only or reclaiming tree. Each durable record contains the original
// COPY stream, not a second implementation of index routing or node splits.
// One immutable generation can be written back while its successor grows.
#include <pthread.h>
#include <stdatomic.h>
#ifdef __linux__
struct rusage_info_v2 { U ri_diskio_bytesread, ri_diskio_byteswritten; };
static struct rusage_info_v2 initial_io;
static int sample_io(struct rusage_info_v2 *v) {
    char buf[1024];
    int fd = open("/proc/self/io",O_RDONLY|O_CLOEXEC);
    if (fd<0) return 0;
    ssize_t n = read(fd,buf,sizeof(buf)-1);
    close(fd);
    if (n<=0) return 0;
    buf[n]=0;
    char *a=strstr(buf,"\nread_bytes: "), *b=strstr(buf,"\nwrite_bytes: ");
    return a && b && sscanf(a," read_bytes: %llu",&v->ri_diskio_bytesread)==1 &&
           sscanf(b," write_bytes: %llu",&v->ri_diskio_byteswritten)==1;
}
#else
#include <libproc.h>
static struct rusage_info_v2 initial_io;
static int sample_io(struct rusage_info_v2 *v) {
    return !proc_pid_rusage(getpid(),RUSAGE_INFO_V2,(rusage_info_t *)v);
}
#endif
enum { RECORD=48, CUT=32*CHUNK, ARENA=128*CHUNK, WIRE=BATCH_BYTES+21 };
// Reserve a header immediately before the payload for single-write records.
static unsigned char frame[64+WIRE];
static unsigned char *const wire = frame+64;
_Static_assert(RECORD <= 64, "record header prefix");
static U length, consumed, mode, before, expected_end, expected_crc;
static U replayed, log_pos, last_end, replay_start;
static int recovering, second;
// NWR5 permits a longer active segment while the preceding cut is
// publishing. Keep the same 96 MiB headroom for the last transaction.
enum { HIGH_WATER=96*CHUNK, LOGICAL_LIMIT=192*CHUNK };
static U wal_clock(void);
#include "src/engine/insert/writeback.h"
#include "src/engine/update/writeback.h"
#include "src/engine/delete/writeback.h"

static int may_defer(U op, U staged, U folded, U logged) {
    // These limits protect replay and the space for one more transaction.
    if (staged >= HIGH_WATER || staged+folded >= LOGICAL_LIMIT || logged >= CUT) return 0;
    switch (op) {
    case 6: return defer_insert(staged, folded, logged);
    case 7: return defer_update(staged, folded, logged);
    case 8: return defer_delete(staged, folded, logged);
    default: return 0;
    }
}
static int elastic;
static U arena_limit;
static atomic_int worker_done;
#if !defined(NX_EMBEDDED) && !defined(NX_SQL)
static pthread_t worker;
#endif
static struct {
    U gate, fsync_ns;
    U setup, opening, stat, copying, closing;
    U header_ns, payload_ns, combined_ns, wal_calls;
    U start, cpu, input, fetch, longest, calls, join, launch, append, sync;
    U hits, misses, evictions, bypass, staged, parallel;
    U read_at, read_pos, read_bytes, io_ok, deferred;
} times;

#ifdef __linux__
static U wal_cpu(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID,&ts)) _exit(7);
    return (U)ts.tv_sec*1000000000+ts.tv_nsec;
}
static U wal_clock(void) { return nanos(); }
#else
static U wal_clock(void) { return clock_gettime_nsec_np(CLOCK_UPTIME_RAW); }
static U wal_cpu(void) { return clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID); }
#endif
static void trace_read(U start, U ns, U pos, U bytes) {
    ++times.calls;
    if (ns > times.longest) {
        times.longest = ns;
        times.read_at = start;
        times.read_pos = pos;
        times.read_bytes = bytes;
    }
}

static void read_at(int fd, unsigned char *p, U n, U at) {
    while (n) {
        ssize_t k = node_pread(fd,p,n,at);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) exit(7);
        p += k;
        n -= k;
        at += k;
    }
}
#include "src/engine/insert/input.h"

static U write_at(int fd, const unsigned char *p, U n, U at) {
    if (fd==store) at=file_offset(at);
    U calls = 0;
    while (n) {
        ++calls;
        ssize_t k = pwrite(fd,p,n,at);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) _exit(7);
        p += k;
        n -= k;
        at += k;
    }
    return calls;
}

#include "src/engine/update/io.h"
#include "src/engine/delete/io.h"
#include "src/engine/wal/wal-reserve.h"

#ifdef NX_SQL
// A group owns its COPY bytes until finish_group. Only the byte reader
// borrows a slice. The WAL always sees the original frame, headers included.
static const unsigned char *operation_input;
#endif
static ssize_t wal_input(unsigned char *p) {
    U n = length-consumed;
    if (n > CHUNK) n = CHUNK;
    const unsigned char *source=wire;
#ifdef NX_SQL
    if (operation_input) source=operation_input;
#endif
    memcpy(p,source+consumed,n);
    consumed += n;
    return n;
}

#include "src/engine/wal/wal-pages.h"

// Charge a window of bytes across adjacent or scattered writes. A slow disk
// can consume the entire interval. Never accumulate credit for a later burst.
static void pace(U deadline) {
    for (;;) {
        U now = wal_clock();
        if (now >= deadline) return;
        U ns = deadline-now;
        struct timespec pause = {(time_t)(ns/1000000000), (long)(ns%1000000000)};
        if (!nanosleep(&pause,NULL)) return;
        if (errno!=EINTR) _exit(7);
    }
}

static void write_paced(Pacer *p, int fd, const unsigned char *data, U n, U pos) {
    while (n) {
        if (p->used==chunk_bytes) {
            U now = wal_clock();
            if (rate) {
                U deadline = p->start + chunk_bytes*1000000000/rate;
                if (now < deadline) {
                    pace(deadline);
                    p->slept += wal_clock()-now;
                }
            }
            p->used = 0;
            p->start = wal_clock();
        }
        U part = chunk_bytes-p->used;
        if (part>n) part = n;
        U start = wal_clock();
        write_at(fd,data,part,pos);
        U ns = wal_clock()-start;
        if (ns>p->longest) {
            p->longest = ns;
            p->at = start;
            p->pos = pos;
            p->bytes = part;
        }
        if (part>p->largest) p->largest = part;
        if (++p->calls==1) boundary("wal-chunk");
        if (fd!=store && pos==0) boundary("wal-map-chunk");
        p->used += part;
        pos += part;
        data += part;
        n -= part;
    }
}

#include "src/engine/insert/groups.h"

static Generation *other(Generation *g) {
    return g == generations ? generations+1 : generations;
}

#ifdef NX_SQL
static void sql_batch_written(Generation *g);
#endif

// Only this worker publishes a head. No foreground code touches publish's
// scratch state or the frozen log descriptor until pthread_join returns.
static void *write_cut(void *arg) {
    Generation *g = arg;
#ifdef NX_FAULTS
    while (getenv("NX_BULK_HOLD")) usleep(1000);
    // Diagnostic build only. Delay the first generation, never the WAL.
    static int first = 1;
    if (first) {
        first = 0;
        U ms = setting("NX_BULK_STALL_MS",0,2000);
        if (ms) pace(wal_clock()+ms*1000000);
    }
#endif
    U t = wal_clock();
    Pacer p = {.start=t};
    U prep = 0;
#ifdef __linux__
    if (g->prepare_insert && sync_policy>=3) {
        prep = write_insert_groups(g,&p);
    } else
#endif
    {
        for (U i=0; i<g->ranges; ++i) {
            Span r = g->spans[i];
            write_paced(&p,store,g->bytes+r.offset,r.length,r.pos);
        }
        if (g->prepare_insert) prep = prepare_insert_sync(store);
    }
#ifdef NX_SQL
    sql_batch_written(g);
#endif
    U written = wal_clock();
    boundary("wal-written");
    if (syncfd(store)) _exit(7);
    U synced = wal_clock(), data_gate = gate_ns, data_call = syscall_ns;
    boundary("wal-data");
    if (publish(g->limit,g->manifest,g->manifest_bytes,&p)) _exit(8);
    U published = wal_clock();
    if (ftruncate(g->fd,0) || syncfd(g->fd)) _exit(8);
    boundary("wal-reset");
    Reservation reserve = reserve_log(g->fd);
    boundary("wal-reserved");
    U end = wal_clock();
    fprintf(stderr,"{\"cut\":%llu,\"bytes\":%llu,\"start\":%llu,\"end\":%llu,"
            "\"write_ns\":%llu,\"sync_ns\":%llu,\"publish_ns\":%llu,\"reset_ns\":%llu,"
            "\"prepare_ns\":%llu,\"data_gate_ns\":%llu,\"data_call_ns\":%llu,\"chunks\":%llu,\"largest\":%llu,\"sleep_ns\":%llu,\"head_bytes\":%llu,"
            "\"reserve_bytes\":%llu,\"reserve_errno\":%llu,\"reserve_ns\":%llu,"
            "\"max_write_ns\":%llu,\"write_at\":%llu,\"write_pos\":%llu,\"write_bytes\":%llu}\n",
            g->cut,g->length,t,end,written-t,synced-written,published-synced,end-published,
            prep,data_gate,data_call,p.calls,p.largest,p.slept,g->manifest ? g->manifest_bytes : (U)HEAD,
            reserve.bytes,reserve.error,reserve.ns,p.longest,p.at,p.pos,p.bytes);
    atomic_store(&worker_done,1);
    return NULL;
}

static void join_cut(void) {
    if (!frozen) return;
    U t = wal_clock();
#if !defined(NX_EMBEDDED) && !defined(NX_SQL)
    if (pthread_join(worker,NULL)) exit(7);
#endif
    times.join += wal_clock()-t;
    release_generation(frozen);
    frozen = NULL;
}

static void checkpoint(void) {
    join_cut();
    if (!active->length) return;
    U t = wal_clock();
    // A branch seals before WAL admission to charge the exact peak.
    if (!active->manifest) seal_generation(active);
    active->prepare_insert = sync_policy>=2 && mode==6;
#ifdef NX_SQL
    if (active->insert_only && sync_policy>=2) active->prepare_insert=1;
#endif
    frozen = active;
    active = other(frozen);
    if (active->length || active->log_bytes) exit(2);
    active->base = position();
    atomic_store(&worker_done,0);
#if defined(NX_EMBEDDED) || defined(NX_SQL)
    // Once selected, finish this entire checkpoint under the publication lock.
    write_cut(frozen);
#else
    if (pthread_create(&worker,NULL,write_cut,frozen)) exit(7);
#endif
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
    boundary("logs-ready");
    if (syncfd(d) || close(d) || rename(tmp,"wal.d")) exit(7);
}

static U open_log(Generation *g, int d, const char *name) {
    struct stat st;
    g->fd = openat(d,name,O_RDWR|O_NOFOLLOW|O_NONBLOCK);
    if (g->fd < 0 || fstat(g->fd,&st) || !S_ISREG(st.st_mode) || st.st_nlink != 1) exit(7);
#ifndef NX_EMBEDDED
    g->bytes = malloc(arena_limit);
    if (!g->bytes) exit(7);
#endif
    g->log_bytes = st.st_size;
    if (!g->log_bytes && reserve_bytes) {
        Reservation r = reserve_log(g->fd);
        initial_reserve += r.bytes;
        initial_errors += r.error != 0;
        ++initial_attempts;
    }
    if (g->log_bytes < RECORD) return UINT64_MAX;
    unsigned char h[RECORD];
    read_at(g->fd,h,RECORD,0);
    return unpack(h+16,8);
}

#include "src/engine/snapshot/session.h"
#ifndef NX_EMBEDDED
static int buffer_session_output(void) {
    size_t bytes=sizeof output;
#ifdef NX_SQL
    // Let the session consume complete blocks while the reader scans on.
    // Writers, explicit transactions and isolated sessions keep the full buffer.
    _Static_assert(sizeof output==VIEW_BATCH_BYTES,"view error boundary");
    size_t block=session==TX_VIEW ? sql_view_buffer() : 0;
    if (block && block<bytes) bytes=block;
#endif
    return setvbuf(stdout,(char *)output,_IOFBF,bytes);
}
#endif
#ifdef NX_SQL
#include "src/engine/snapshot/sql-latest.h"
#endif
#include "src/engine/compare/value.h"

// Validate the one explicit transaction *before* truncating the data file.
// A damaged newer slot without evidence of an interrupted write is fatal.
static void check_pair_log(Generation *g) {
    unsigned char h[RECORD];
    if (g->log_bytes<RECORD) exit(2);
    read_at(g->fd,h,RECORD,0);
    U kind = unpack(h+4,4), n = unpack(h+32,4);
    if (memcmp(h,"NWR5",4) || (kind!=10 && kind!=11) ||
        unpack(h+44,4)!=crc32(0,h,44) || unpack(h+8,8)!=token ||
        unpack(h+16,8)!=durable_seq || durable_seq==UINT64_MAX ||
        unpack(h+24,8)!=durable_seq+1 || n<30 || n>WIRE || g->log_bytes!=RECORD+n)
        exit(2);
    read_at(g->fd,wire,n,RECORD);
    if (unpack(h+36,4)!=crc32(0,wire,(uInt)n)) exit(2);
}

#if defined(NX_EMBEDDED) || defined(NX_SQL)
static void check_epochs(Generation *first);
#endif
U bk_wal_open(U reuse) {
#ifdef NX_EMBEDDED
    if (resident_resume()) return 0;
#endif
    if (reuse>=TX_VIEW) {
        session = reuse;
        reuse = 3;
    }
    managed_wal = !!reuse;
    compact_wal = reuse>=2;
    elastic = reuse==3;
#ifdef __linux__
    sync_policy = elastic ? setting("NX_WAL_SYNC_POLICY",0,4) : 0;
#else
    sync_policy = elastic ? setting("NX_WAL_SYNC_POLICY",0,2) : 0;
#endif
    atomic_store(&collisions,0);
    initial_reserve = initial_errors = initial_attempts = 0;
    reserve_bytes = elastic ? setting("NX_WAL_RESERVE_MIB",0,32)*CHUNK : 0;
    arena_limit = elastic ? ARENA+HIGH_WATER-CUT : ARENA;
    replay_start = wal_clock();
    dir = open(".",O_RDONLY|O_DIRECTORY);
    if (dir < 0) return 7;
#ifdef NX_SQL
    if (session==TX_VIEW && read_latest_sql()) return 0;
#endif
    if (flock(dir,LOCK_EX|LOCK_NB)) return errno == EWOULDBLOCK ? 9 : 7;
#if defined(NX_EMBEDDED_SQL)
    kv_head.enabled=0;
#elif defined(NX_EMBEDDED)
    kv_head.enabled=1;
#elif !defined(NX_SQL)
    kv_head.enabled=(session==TX_VIEW && channel<0);
#endif
    int err = snapshot(1);
    if (err) return err;
#if defined(NX_SQL) || defined(NX_EMBEDDED)
    if (article_index || pair_fd>=0) return 2;
#else
    if (channel>=0 && (!article_index || pair_fd>=0)) return 2;
#endif
    if (managed_wal) {
        if (article_index && session!=TX_VIEW && !(session==TX_APPLY && article_input)) return 2;
        if (!recycling || unpack(footer_bytes+4,4)!=3 ||
            unpack(footer_bytes+48,4)!=crc32(0,footer_bytes,48)) return 2;
        if (pinned && !session) return 9;
        if (flock(store,(pinned ? LOCK_SH : LOCK_EX)|LOCK_NB))
            return errno==EWOULDBLOCK ? 9 : 7;
        if ((durable_seq || pair_damaged) && !has_log()) return 2;
        seq = durable_seq;
    } else {
        if (head_bytes != HEAD || recycling) return 2;
        unsigned char footer[FOOT];
        read_at(store,footer,FOOT,size-FOOT);
        if (unpack(footer+4,4) != 2 || unpack(footer+48,4) != crc32(0,footer,48)) return 2;
    }
    configure_pages();
#ifdef NX_SQL
    if (branch_peer>=0) {
        // Requests share one serial reader. Never bypass it with direct pread.
        parallel_points=0;
        reserve_bytes=0;
    }
#endif
    if (!has_log()) create_logs();
    // A crash may have left a renamed head or a partially written suffix.
    // Persist the choice before discarding either log or any trailing bytes.
    if (syncfd(dir)) return 7;
    int d = open("wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (d < 0) return 7;
    U a = open_log(generations,d,"a"), b = open_log(generations+1,d,"b");
    if (pair_fd>=0) {
        if (generations[0].log_bytes && generations[1].log_bytes) return 2;
        if (pair_damaged) check_pair_log(generations[0].log_bytes ? generations : generations+1);
        // A process may have died after a complete slot write but before
        // fsync. Persist the selected image before discarding its redo.
        if ((generations[0].log_bytes || generations[1].log_bytes) && syncfd(pair_fd)) return 7;
    }
    active = a <= b ? generations : generations+1;
    int trim_suffix=1;
#if defined(NX_EMBEDDED) || defined(NX_SQL)
    check_epochs(active);
#endif
#if defined(NX_EMBEDDED_SQL) || defined(NX_SQL)
    // Even a same-size truncate changes mtime and invalidates other SQL
    // sessions' pinned or parked views. Still trim abandoned appends.
    struct stat current_nodes;
    if (fstat(store,&current_nodes)) return 7;
    if ((U)current_nodes.st_size<file_offset(size)) return 2;
    trim_suffix=(U)current_nodes.st_size>file_offset(size);
#endif
#ifdef NX_EMBEDDED
    // A complete slot may still only be in the OS cache. Make the selected
    // root durable before dropping redo, even if no replay is necessary.
    if (kv_head.stride && (active->log_bytes || other(active)->log_bytes)) {
        int h=open_kv_head();
        if (HEAD_SYNC(h) || close(h)) return 7;
    }
#elif !defined(NX_SQL)
    // Standalone viewing is limited to fully checkpointed embedded files.
    if (kv_head.stride) {
        struct stat st;
        if (kv_head.damaged || active->log_bytes || other(active)->log_bytes) return 2;
        if (fstat(store,&st)) return 7;
        if ((U)st.st_size!=file_offset(size)) return 2;
        trim_suffix=0;
    }
#endif
    if (close(d) || (trim_suffix && ftruncate(store,file_offset(size)))) return 7;
    active->base = position();
#ifdef NX_EMBEDDED
    parallel_points = 0;
    session = TX_APPLY; // also checkpoint standalone NWR5 redo before a group
#else
    if (buffer_session_output()) return 7;
#endif
    recovering = wal_enabled = 1;
    return 0;
}

static const char *record_type(void) {
    if (elastic) return "NWR5";
    if (compact_wal) return "NWR4";
    return managed_wal ? "NWR3" : "NWL1";
}

static void log_edit(U delta_crc);
#include "src/engine/transaction/group.h"

#include "src/engine/recovery/next-record.h"

static void log_edit(U delta_crc) {
    unsigned char h[RECORD] = {0};
#if defined(NX_EMBEDDED) && !defined(NX_EMBEDDED_SQL)
    // A single group remains interoperable with NWR5 readers. Continuations
    // require replay in the same allocation epoch. Old readers reject them.
    memcpy(h,active->log_bytes ? "NXK6" : record_type(),4);
#elif defined(NX_EMBEDDED_SQL)
    memcpy(h,"NWE6",4);
#elif defined(NX_SQL)
    memcpy(h,branch_peer<0 && (mode==TX_GROUP || mode==TX_APPEND) ? "NWS6" : record_type(),4);
#else
    memcpy(h,record_type(),4);
#endif
    pack(h+4,4,mode);
    pack(h+8,8,token);
    pack(h+16,8,before);
    pack(h+24,8,position());
    pack(h+32,4,length);
    pack(h+36,4,crc32(0,wire,(uInt)length));
    pack(h+40,4,delta_crc);
    pack(h+44,4,crc32(0,h,44));
    U t = wal_clock();
#ifdef NX_EMBEDDED_STOP
    if (host_half()) {
        write_at(active->fd,h,RECORD,active->log_bytes);
        write_at(active->fd,wire,length/2,active->log_bytes+RECORD);
        boundary("wal-half");
    }
#endif
#ifdef NX_FAULTS
    if (getenv("NX_BULK_KILL")) {
        write_at(active->fd,h,RECORD,active->log_bytes);
        write_at(active->fd,wire,length/2,active->log_bytes+RECORD);
        boundary("wal-half");
    }
#endif
    // SQL and embedded transactions both own the reserved frame prefix.
    // Preserve the fault-injection boundary above and the sync below.
    if (mode == 6
#if defined(NX_EMBEDDED) || defined(NX_SQL)
        || mode == TX_GROUP || mode == TX_APPEND
#endif
    ) {
        memcpy(wire-RECORD,h,RECORD);
        times.wal_calls = write_at(active->fd,wire-RECORD,RECORD+length,active->log_bytes);
        times.combined_ns = wal_clock()-t;
    } else if (elastic && mode == 7) {
        times.wal_calls = append_update(active->fd,active->log_bytes,h);
        times.combined_ns = wal_clock()-t;
    } else if (elastic && mode == 8) {
        times.wal_calls = append_delete(active->fd,active->log_bytes,h);
        times.combined_ns = wal_clock()-t;
    } else {
        times.wal_calls = write_at(active->fd,h,RECORD,active->log_bytes);
        U middle = wal_clock();
        times.header_ns = middle-t;
        times.wal_calls += write_at(active->fd,wire,length,active->log_bytes+RECORD);
        times.payload_ns = wal_clock()-middle;
    }
    active->log_bytes += RECORD+length;
    U written = wal_clock();
    if (syncfd(active->fd)) exit(8);
    times.sync = wal_clock()-written;
    times.gate = gate_ns;
    times.fsync_ns = syscall_ns;
    times.append = written-t;
    boundary("wal-sync");
}

// Replies and completed background jobs are separate JSON lines. Binary
// COPY results use stdout. Never send a success reply during recovery.
static U wal_end(U rows, U height) {
    if (mode >= 6 && mode <= 8) {
        finish_branch();
        times.staged = active->length-staged_start;
        if (!times.staged && !folded) return 2;
        if (compact_wal) collect_retired();
        U crc = crc32(allocation_crc,active->bytes+staged_start,(uInt)times.staged);
        if (managed_wal) {
            committed = size;
            crc = crc32(crc,footer_bytes,FOOT);
            if (group_mode) return finish_operation(crc);
            if (++seq==0) return 6;
        }
        if (recovering) {
            if (position() != expected_end || crc != expected_crc) return 2;
            ++replayed;
            return 0;
        }
        log_edit(crc);
        int cut = active->length+generation_folded >= CUT || active->log_bytes >= CUT;
#ifdef NX_FAULTS
        if (!frozen && getenv("NX_BULK_HOLD")) cut = 1;
#endif
        // No new writer is started while the previous map is pending.
        // The two WAL files preserve the exact cut boundary for replay.
        if (elastic && cut && frozen && !atomic_load(&worker_done) &&
            may_defer(mode, active->length, generation_folded, active->log_bytes)) {
            times.deferred = 1;
            cut = 0;
        }
        if (cut) {
            checkpoint();
            if (serial_write) join_cut();
        }
    } else if (comparing) {
        comparing = 0;
        if (!rows) return 4;
        return different || compared!=expected_bytes ? 10 : 0;
    }
#ifndef NX_EMBEDDED
    else {
#ifdef NX_SQL
        // No queued or stdio output belongs to this complete point.
        if (point_output) {
            if (session!=TX_VIEW || mode!=4 || rows>1 || final_read || follow_interval) return 2;
            point_output=NULL;
            (void)sql_point_publish(point_used);
            return 0;
        }
        // A single match has a second COPY reply. Keep the first one in
        // order in stdout and flush both with the final release marker.
        if (follow_interval) {
            if (session!=TX_VIEW || mode!=4 || final_read) return 2;
            if (continue_point(rows)) return 0;
        }
        if (final_read) {
            if (session!=TX_VIEW || mode!=4) return 2;
            if ((final_read==VIEW_LAST_POINT || final_read==VIEW_CHAIN) && rows>1) return 2;
            if (final_read==VIEW_LAST_INDEX_ROW && rows!=1) return 2;
            sql_end_read();
            final_read=0;
            parked_after_reply=1;
        }
#endif
        if (fflush(stdout)) return 7;
#ifdef NX_SQL
        // SQL engines redirect stderr to /dev/null. The COPY stream and
        // release marker are complete. No client consumes a WAL timing line.
        if (session==TX_VIEW && mode==4) return 0;
#endif
    }
#endif
    U stop = wal_clock(), cpu = wal_cpu()-times.cpu;
    struct rusage_info_v2 io;
    U ok = times.io_ok && sample_io(&io);
    U rd = ok ? io.ri_diskio_bytesread-initial_io.ri_diskio_bytesread : 0;
    U wr = ok ? io.ri_diskio_byteswritten-initial_io.ri_diskio_byteswritten : 0;
    fprintf(stderr,"{\"mode\":%llu,\"rows\":%llu,\"levels\":%llu,\"start\":%llu,\"ns\":%llu,"
            "\"gate_ns\":%llu,\"fsync_ns\":%llu,\"collisions\":%llu,\"header_ns\":%llu,\"payload_ns\":%llu,\"combined_ns\":%llu,\"wal_calls\":%llu,"
            "\"setup_ns\":%llu,\"open_ns\":%llu,\"stat_ns\":%llu,\"copy_ns\":%llu,\"close_ns\":%llu,"
            "\"cpu_ns\":%llu,\"input_ns\":%llu,\"read_ns\":%llu,\"max_read_ns\":%llu,"
            "\"preads\":%llu,\"reads\":%llu,\"append_ns\":%llu,\"sync_ns\":%llu,"
            "\"join_ns\":%llu,\"launch_ns\":%llu,\"growth\":%llu,\"wal_bytes\":%llu,"
            "\"size\":%llu,\"pending\":%llu,\"seq\":%llu,\"reused\":%llu,\"retired\":%llu,"
            "\"folded\":%llu,\"slack\":%llu,\"staged\":%llu,\"free\":%llu,\"hits\":%llu,\"misses\":%llu,"
            "\"evictions\":%llu,\"bypass\":%llu,\"parallel\":%llu,"
            "\"read_at\":%llu,\"read_pos\":%llu,\"read_bytes\":%llu,"
            "\"io_ok\":%llu,\"disk_read\":%llu,\"disk_write\":%llu,\"deferred\":%llu}\n",mode,rows,height,times.start,stop-times.start,
            times.gate,times.fsync_ns,atomic_load(&collisions),times.header_ns,times.payload_ns,times.combined_ns,times.wal_calls,
            times.setup,times.opening,times.stat,times.copying,times.closing,
            cpu,times.input,times.fetch,times.longest,times.calls,reads,times.append,times.sync,
            times.join,times.launch,size-physical_start,mode>=6 && mode<=8 ? length+RECORD : 0,
            size,active->length,seq,reclaimed-reused_start,retired-retired_start,
            folded,slack,times.staged,free_bytes,times.hits,times.misses,times.evictions,times.bypass,times.parallel,
            times.read_at,times.read_pos,times.read_bytes,ok,rd,wr,times.deferred);
    return 0;
}

static void reset_command(void) {
    begin = end = consumed = reads = transferred = window = available = next_read = 0;
    memset(pages[1],0,4);
    memset(&times,0,sizeof times);
    minimum = 32768;
    group_enabled = slack = 0;
    allocation_crc = 0;
    first_retire = count;
    folded = 0;
    staged_start = active->length;
    physical_start = size;
    reused_start = reclaimed;
    retired_start = retired;
}

// Commands 4,6,7,8 consume the private file "batch" (same COPY input as
// PostgreSQL). 3 streams the entire tree, 9 requests a durable checkpoint.
U bk_wal_next(void) {
    for (;;) {
        reset_command();
        if (group_left) return group_next();
        if (recovering) {
            if (next_record()) return mode;
            if (!second && other(active)->log_bytes) {
                second = 1;
                if (active->length) {
                    // Keep recovery bounded to the same two arenas even
                    // after a crash with both segments containing edits.
                    Generation *old = active;
                    seal_generation(old);
                    write_cut(old);
                    release_generation(old);
                }
                active = other(active);
                active->base = position();
                log_pos = 0;
                continue;
            }
            if (active->log_bytes && syncfd(active->fd)) exit(7);
            if (session || recovered_group || active->length+generation_folded >= CUT || active->log_bytes >= CUT) {
                checkpoint();
                join_cut();
            }
            recovering = 0;
            if (session) start_session();
#ifdef NX_SQL
            sql_storage_ready(token,seq);
#endif
            fprintf(stderr,"{\"ready\":%llu,\"token\":%llu,\"replayed\":%llu,\"size\":%llu,\"seq\":%llu,"
                    "\"sync_policy\":%llu,\"reserve_target\":%llu,\"reserved\":%llu,\"attempts\":%llu,\"errors\":%llu,"
                    "\"cache_bytes\":%llu,\"chunk_bytes\":%llu,\"rate\":%llu}\n",
                    wal_clock()-replay_start,token,replayed,size,seq,sync_policy,reserve_bytes,initial_reserve,initial_attempts,initial_errors,cache_budget,chunk_bytes,rate);
            reset_command();
        }
#ifdef NX_EMBEDDED
        // The caller owns the directory lock and releases scratch on return.
        return embedded_next();
#else
        unsigned char cmd;
        if (session && !session_done) {
#ifdef NX_SQL
            if (session!=TX_VIEW)
#endif
            {
                times.start = wal_clock();
                times.cpu = wal_cpu();
            }
            if (session_next()) return mode;
        }
        ssize_t k = session ? 0 : read(STDIN_FILENO,&cmd,1);
        if (k < 0 && errno == EINTR) continue;
        if (k < 0) exit(7);
#ifdef NX_SQL
        if (!k && session==TX_VIEW) sql_writer_drain();
#endif
        if (!k) {
            join_cut();
            if (pair_fd>=0 && close(pair_fd)) exit(7);
            if (close(store) || close(dir)) exit(7);
            for (int i=0; i<2; ++i) {
                if (generations[i].fd>=0 && close(generations[i].fd)) exit(7);
                free(generations[i].bytes);
                free(generations[i].spans);
            }
            free(slots);
            for (Pool *c=pools; c<pools+3; ++c) {
                free(c->tags);
                free(c->bytes);
            }
            free(holes);
            return 0;
        }
        times.start = wal_clock();
        times.io_ok = sample_io(&initial_io);
        times.cpu = wal_cpu();
        mode = cmd;
        before = position();
        if (mode == 9) {
            checkpoint();
            join_cut();
            if (wal_end(0,0)) exit(7);
            continue;
        }
        if (mode == 3) return mode;
        if (mode != 4 && (mode < 6 || mode > 8)) exit(2);
        struct stat st;
        U t = wal_clock();
        times.setup = t-times.start;
        int f = open("batch",O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
        U opened = wal_clock();
        if (f < 0 || fstat(f,&st) || !S_ISREG(st.st_mode) || (U)st.st_size > WIRE) exit(7);
        U checked = wal_clock();
        length = st.st_size;
        if (elastic && mode == 6) insert_input(f,wire,length);
        else if (elastic && mode == 7) update_input(f,wire,length);
        else read_at(f,wire,length,0);
        U copied = wal_clock();
        if (close(f)) exit(7);
        U done = wal_clock();
        times.input = done-times.start;
        times.opening = opened-t;
        times.stat = checked-opened;
        times.copying = copied-checked;
        times.closing = done-copied;
        return mode;
#endif
    }
}
