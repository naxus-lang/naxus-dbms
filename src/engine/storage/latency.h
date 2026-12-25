// Extra clocks for the isolated edit experiments. No change to sync order.
#ifdef NX_LATENCY
static struct {
    U start_cpu, load_start, map_time, opened, resume_start, dir_start, resumed;
    U first_node, reads_ns, body_io, index_io, pwrites, before_end_cpu;
    U data_start, data_end, data_cpu, head_begin, head_end, head_cpu;
    U group_end, run_end, buffer_end;
    U dir_cpu, map_write, map_merge;
} lat;

static U thread_cpu(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts)) exit(7);
    return (U)ts.tv_sec*1000000000 + ts.tv_nsec;
}

static int timed_sync(int fd, U *begin, U *end, U *cpu) {
    U t = thread_cpu();
    *begin = nanos();
    int err = syncfd(fd);
    *end = nanos();
    *cpu = thread_cpu()-t;
    return err;
}

#define TRACE(code) do { code; } while (0)
#define DATA_SYNC(fd) timed_sync(fd, &lat.data_start, &lat.data_end, &lat.data_cpu)
#define HEAD_SYNC(fd) timed_sync(fd, &lat.head_begin, &lat.head_end, &lat.head_cpu)
// Time data writes and stream seeks that can force buffered output. The
// final flush is already a separate phase. Count positioned writes there too.
#define DATA_IO(err, positioned) do { \
    U tick = nanos(); \
    if (err) exit(7); \
    U span = nanos()-tick; \
    if (positioned) lat.pwrites++; \
    if (!ready_at) { \
        if (lat.first_node) lat.index_io += span; else lat.body_io += span; \
    } \
} while (0)

static void trace_edit(U end) {
    U cpu = thread_cpu()-lat.start_cpu;
    U data_sync = lat.data_end-lat.data_start;
    U head_sync = lat.head_end-lat.head_begin;
    U open_time = lat.opened-start-lat.map_time;
    U body = lat.first_node-lat.resumed-lat.body_io;
    U other = ready_at-lat.first_node-lat.reads_ns-lat.index_io;
    // Phase fields from open to finish partition the elapsed time exactly.
    fputs("{",stderr);
#define FIELD(key, value) fprintf(stderr, "\"" #key "\":%llu,", (unsigned long long)(value))
    FIELD(open, open_time);
    FIELD(free_map, lat.map_time);
    FIELD(input, lat.resume_start-lat.opened);
    FIELD(resume, lat.dir_start-lat.resume_start);
    FIELD(dir_sync, lat.resumed-lat.dir_start);
    FIELD(payload, body);
    FIELD(payload_io, lat.body_io);
    FIELD(node_read, lat.reads_ns);
    FIELD(index_io, lat.index_io);
    FIELD(index_other, other);
    FIELD(flush, flushed_at-ready_at);
    FIELD(last_group, lat.group_end-ready_at);
    FIELD(last_run, lat.run_end-lat.group_end);
    FIELD(fflush, lat.buffer_end-lat.run_end);
    FIELD(resize, flushed_at-lat.buffer_end);
    FIELD(data_sync, data_sync);
    FIELD(data_close, synced_at-flushed_at-data_sync);
    FIELD(free_merge, lat.map_merge);
    FIELD(free_write, lat.map_write);
    FIELD(head_sync, head_sync);
    FIELD(head_other, head_at-synced_at-head_sync-lat.map_merge-lat.map_write);
    FIELD(dir_before, before_at-head_at);
    FIELD(rename, renamed_at-before_at);
    FIELD(dir_after, done_at-renamed_at);
    FIELD(finish, end-done_at);
    FIELD(cpu, cpu);
    FIELD(pre_cpu, lat.before_end_cpu-lat.start_cpu);
    FIELD(data_sync_cpu, lat.data_cpu);
    FIELD(head_sync_cpu, lat.head_cpu);
    FIELD(dir_sync_cpu, lat.dir_cpu);
    FIELD(old_ranges, original);
    fprintf(stderr, "\"pwrites\":%llu}\n",(unsigned long long)lat.pwrites);
#undef FIELD
}
#else
#define TRACE(code) ((void)0)
#define DATA_SYNC(fd) syncfd(fd)
#define HEAD_SYNC(fd) syncfd(fd)
#define DATA_IO(err, positioned) do { if (err) exit(7); } while (0)
#endif
