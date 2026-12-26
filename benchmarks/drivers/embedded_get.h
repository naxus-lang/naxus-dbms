// Linked only into the temporary diagnostic copies of the independent app.
// snapshot_usage runs outside the measured operations, before each group.
int save_field=1, save_other=1;
static int tracing_get, mask_field, mask_other;
static void select_probe(U point) {
    tracing_get=point==1 || point==6 || point==11;
    const char *test=getenv("KV_GET_PROBE");
    if (!test || (strcmp(test,"all") && strcmp(test,"field") && strcmp(test,"save"))) abort();
    mask_other=strcmp(test,"all")!=0;
    mask_field=mask_other && strcmp(test,"field")!=0;
}

#ifdef GET_TRACE
// No printing or allocation inside the samples. Cumulative counters permit
// attribution without reading a clock at every low-level access.
U calls, fields;
enum { BOUNDS=14 };
static struct { U ns, guards, gets; } marks[COUNT][BOUNDS];
static unsigned next_mark, row;
void get_mark(U at) {
    // Full-table validation may run after a snapshot and before start_sample.
    if (!tracing_get || (!next_mark && at!=0)) return;
    U t=clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW);
    if (row>=COUNT || at>=BOUNDS || next_mark!=at) {
        fprintf(stderr,"get %u, expected boundary %u, observed %llu\n",row,next_mark,at);
        abort();
    }
    next_mark++;
    marks[row][at].ns=t;
    marks[row][at].guards=calls;
    marks[row][at].gets=fields;
    if (at==BOUNDS-1) { row++; next_mark=0; }
}
static void flush_marks(void) {
    if (row!=COUNT || next_mark) abort();
    FILE *f=fopen(getenv("KV_GET_TRACE"),"wx");
    if (!f) abort();
    for (int i=0;i<COUNT;i++) {
        for (int j=1;j<BOUNDS;j++) {
            fprintf(f,"%llu %llu %llu\n",
                    marks[i][j].ns-marks[i][j-1].ns,
                    marks[i][j].guards-marks[i][j-1].guards,
                    marks[i][j].gets-marks[i][j-1].gets);
        }
    }
    if (fclose(f)) abort();
}
#endif
