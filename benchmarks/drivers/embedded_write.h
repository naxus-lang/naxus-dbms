// Diagnostic build only. There is one synchronous writer. Buffer the whole
// run and write the trace only after the independent application closes.
enum { STEPS=19 };
typedef struct {
    U ns[STEPS], syncs, wal_bytes, data_bytes, head_bytes, spans;
} WriteTrace;
static WriteTrace trace[OPS-2][COUNT], current;
static U previous;
static int recording, logged;

static U begin_trace(void) {
    current=(WriteTrace){0};
    recording=1;
    logged=0;
    return previous=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
}

void write_mark(int index) {
    if (!recording) return;
    U now=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    if (index<0 || index>=STEPS-1) abort();
    if (index==3) ++logged;
    current.ns[index]+=now-previous;
    previous=now;
}

void count_sync(void) {
    if (recording) current.syncs++;
}

void write_sizes(U wal, U data, U head, U spans) {
    if (!recording) return;
    current.wal_bytes+=wal;
    current.data_bytes+=data;
    current.head_bytes+=head;
    current.spans+=spans;
}

static void finish_trace(U op, U end) {
    recording=0;
    if (op<2) {
        if (logged || current.syncs) abort();
        return;
    }
    if (logged!=1 || !current.wal_bytes || !current.syncs ||
        (op==5)!=(current.ns[0]!=0)) abort();
    current.ns[STEPS-1]=end-previous;
    trace[op-2][used[op]]=current;
}

static void flush_trace(void) {
    FILE *f=fopen(getenv("KV_WRITE_TRACE"),"wx");
    if (!f) abort();
    for (int i=2;i<OPS;i++) {
        if (used[i]!=COUNT) abort();
        for (int j=0;j<COUNT;j++) {
            const WriteTrace *t=&trace[i-2][j];
            fprintf(f,"%d %d %llu %llu %llu %llu %llu",i,j,t->syncs,
                    t->wal_bytes,t->data_bytes,t->head_bytes,t->spans);
            for (int k=0;k<STEPS;k++) fprintf(f," %llu",t->ns[k]);
            fputc('\n',f);
        }
    }
    if (fclose(f)) abort();
}
