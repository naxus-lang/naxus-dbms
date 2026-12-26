// Cooperative writeback under the directory and execution locks. Always
// work on previously acknowledged transactions, before admitting a new one.
// The two WAL files delimit the allocation epochs used by redo.
enum { KV_EPOCH=128, KV_BYTES=4*CHUNK, KV_SLICE=64*1024, KV_RUNS=16 };
enum { CUT_PAGES, CUT_SYNC, CUT_HEAD, CUT_RESET };

static void freeze_epoch(Resident *r) {
    if (frozen || !active->length || !active->log_bytes) fail(2);
    // Sealing reorders the free map. Rebuild the group from its owned
    // input against the successor before attempting WAL admission.
    discard_preview(&r->preview);
    copy_map(r);
    seal_generation(active);
    if (save_map(r) || !detach(active->manifest)) fail(7);
    r->saved[r->turn]=*active;
    frozen=active;
    r->turn=1-r->turn;
    active=other(frozen);
    active->base=seq;
    r->saved[r->turn].base=seq;
    if (pinned) r->cursor=r->original;
    KV_STOP("kv-frozen");
}

static void checkpoint_slice(Resident *r) {
    Generation *g=frozen;
    int i=1-r->turn;
    switch (r->cut.phase) {
    case CUT_PAGES: {
        U left=KV_SLICE;
        for (int n=0;n<KV_RUNS && left && r->cut.span<g->ranges;n++) {
            Span s=g->spans[r->cut.span];
            U offset=r->cut.offset;
            U part=s.length-offset;
            if (part>left) part=left;
            write_at(store,g->bytes+s.offset+offset,part,s.pos+offset);
            left-=part;
            r->cut.offset+=part;
            if (r->cut.offset==s.length) {
                ++r->cut.span;
                r->cut.offset=0;
            }
            KV_STOP("wal-chunk");
        }
        if (fstat(store,&r->nodes)) fail(7);
        KV_STOP("kv-slice");
        if (r->cut.span==g->ranges) {
            if ((U)r->nodes.st_size!=g->limit) fail(7);
            r->cut.phase=CUT_SYNC;
            KV_STOP("wal-written");
        }
        break;
    }
    case CUT_SYNC:
        if (syncfd(store)) fail(7);
        r->cut.phase=CUT_HEAD;
        KV_STOP("wal-data");
        break;
    case CUT_HEAD: {
        Pacer p={.start=wal_clock()};
        if (publish(g->limit,g->manifest,g->manifest_bytes,&p) ||
            fstatat(call.root,"tree.nxb",&r->head,AT_SYMLINK_NOFOLLOW)) fail(7);
        if (kv_head.stride && !matches_kv_head(&r->head)) fail(7);
        // A larger manifest installs a new inode. Never carry the old
        // descriptor into a later publication on the replacement.
        if ((r->layout.dev!=kv_head.dev || r->layout.ino!=kv_head.ino) &&
            release_head(r)) fail(7);
        r->layout=kv_head;
        r->cut.phase=CUT_RESET;
        break;
    }
    case CUT_RESET:
        // The selected slot or replacement is durable. Only this
        // segment can be recycled. The successor may already contain WAL.
        if (ftruncate(g->fd,0) || syncfd(g->fd) || fstat(g->fd,&r->log[i])) fail(7);
        KV_STOP("wal-reset");
        free(g->manifest);
        free(g->spans);
        r->saved[i]=(Generation){0};
        *g=(Generation){.fd=r->logs[i]};
        frozen=NULL;
        memset(&r->cut,0,sizeof r->cut);
        break;
    }
}

static void advance_checkpoint(Resident *r,int drain) {
    int due=active->length && (drain || seq-active->base>=KV_EPOCH ||
                              active->length>=KV_BYTES || active->log_bytes>=KV_BYTES);
    if (!due && !frozen) return;
    call.maintaining=1;
    if (due) {
        // Backpressure: never reuse a segment or start writing pages that
        // can alias the published root until the previous cut is durable.
        while (frozen) checkpoint_slice(r);
        freeze_epoch(r);
    } else checkpoint_slice(r);
    if (drain) while (frozen) checkpoint_slice(r);
    call.maintaining=0;
}
