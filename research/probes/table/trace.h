// Diagnostic build only. Keep the samples off the filesystem until shutdown.
// The rusage counters include the worker, the CPU clock covers just the caller.
#include <sys/resource.h>
typedef struct {
    U seq, replay, start, input, warm, keys, rows, max_key, max_row;
    U validated, prepared, appended, synced, applied, cpu, minor, major;
} Trace;
static Trace samples[4096], *active;
static U collected, boot_start, pages_end, log_open, replay_end;
static struct rusage initial_usage;

static U ticks(void) { return clock_gettime_nsec_np(CLOCK_UPTIME_RAW); }
static U cpu(void) { return clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID); }

static void tracing(void) {
    if (collected >= 4096 || getrusage(RUSAGE_SELF,&initial_usage)) fail("trace");
    active = &samples[collected++];
    active->cpu = cpu();
    active->start = ticks();
}

static void finish_trace(void) {
    Trace *t = active;
    t->applied = ticks();
    t->cpu = cpu() - t->cpu;
    struct rusage r;
    if (getrusage(RUSAGE_SELF,&r)) fail("trace");
    t->minor = r.ru_minflt-initial_usage.ru_minflt;
    t->major = r.ru_majflt-initial_usage.ru_majflt;
    active = NULL;
}

static void dump_trace(void) {
    FILE *f = fopen("trace.csv","a");
    if (!f) fail("trace file");
    fprintf(f,"boot,%llu,%llu,%llu,%llu\n",boot_start,pages_end,log_open,replay_end);
    for (U i=0; i<collected; ++i) {
        Trace t = samples[i];
        fprintf(f,"tx,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                t.seq,t.replay,t.start,t.input,t.warm,t.keys,t.rows,t.max_key,t.max_row,
                t.validated,t.prepared,t.appended,t.synced,t.applied,t.cpu,t.minor,t.major);
    }
    if (fclose(f)) fail("trace close");
}
