#ifdef __linux__
// Keep the insert experiment separate from update/delete checkpointing.
static U write_insert_groups(Generation *g, Pacer *p) {
    const U window = 4*CHUNK;
    U pending_bytes = 0, prep = 0;
    // A full 4 MiB window takes at least 10.4 ms at 384 MiB/s.
    // Count writeback itself against the budget. No carry between groups.
    U window_start = wal_clock();
    for (U i=0; i<g->ranges; ++i) {
        Span r = g->spans[i];
        while (r.length) {
            U n = window-pending_bytes;
            if (n>r.length) n = r.length;
            write_paced(p,store,g->bytes+r.offset,n,r.pos);
            r.offset += n;
            r.pos += n;
            r.length -= n;
            pending_bytes += n;
            if (pending_bytes==window) {
                prep += prepare_insert_sync(store);
                if (sync_policy==4) {
                    U deadline = window_start+window*1000000000/(384*CHUNK);
                    U now = wal_clock();
                    if (now<deadline) {
                        pace(deadline);
                        p->slept += wal_clock()-now;
                    }
                    window_start = wal_clock();
                }
                pending_bytes = 0;
            }
        }
    }
    if (pending_bytes) prep += prepare_insert_sync(store);
    return prep;
}
#endif
