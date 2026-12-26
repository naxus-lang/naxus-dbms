// One bounded NWR5 record per transaction. Mode 11 retains append-only
// placement during redo even when the reader that pinned the root is gone.
enum { TX_GROUP=10, TX_APPEND=11, TX_MAX=64 };
static unsigned char *group;
static U transaction_start;
static U group_bytes, group_at, group_left, group_mode, group_crc;

static int receive_bytes(unsigned char *p, U n, int allow_eof) {
    while (n) {
        ssize_t k = read(STDIN_FILENO,p,n);
        if (k<0 && errno==EINTR) continue;
        if (k<0) exit(7);
        if (!k && allow_eof) return 0;
        if (!k) exit(2);
        p += k;
        n -= k;
        allow_eof = 0;
    }
    return 1;
}

static U receive_block(unsigned char *p, U limit) {
    unsigned char h[4];
    receive_bytes(h,4,0);
    U n = unpack(h,4);
    if (n>limit) exit(6);
    receive_bytes(p,n,0);
    return n;
}

static U group_next(void) {
    if (group_bytes-group_at<5) exit(2);
    mode = group[group_at];
    length = unpack(group+group_at+1,4);
    group_at += 5;
    if (mode<6 || mode>8 || length<21 || length>group_bytes-group_at) exit(2);
    memcpy(wire,group+group_at,length);
    group_at += length;
    --group_left;
    if (!group_left && group_at!=group_bytes) exit(2);
    return mode;
}

static U begin_group(U kind, U bytes) {
#ifdef NX_EMBEDDED
    if (bytes<4) exit(2);
    // The same placement and CRC must be reproducible on redo. Earlier
    // retirements are eligible at entry only. The embedded preview stores
    // their new bytes separately until admission succeeds.
    memset(bins,0,sizeof bins);
    used_slots=generation_folded=0;
    group_start=0;
    if (active->length) {
        first_retire=original;
        collect_retired();
        first_retire=count;
    }
    group_start=active->length;
#else
    if (bytes<4 || active->length || frozen) exit(2);
#endif
    group_mode = kind;
    group_bytes = bytes;
    group_left = unpack(group,4);
    if (!group_left || group_left>TX_MAX) exit(2);
    group_at = 4;
    group_crc = 0;
#ifdef NX_SQL
    if (branch_peer>=0 && kind!=TX_APPEND) exit(2);
#endif
    if (kind==TX_APPEND) cursor = original;
    return group_next();
}

static U session_next(void) {
    unsigned char h[16];
    if (session==TX_VIEW) {
        if (!receive_bytes(h,1,1)) return 0;
        mode = h[0];
        if (mode==5) {
            // hint, publication, minimum score, inclusive lower and upper IDs
            memset(wire,0,18);
            receive_bytes(wire,3,0);
            receive_bytes(wire+6,4,0);
            receive_bytes(wire+14,4,0);
            length = 18;
        } else if (mode==4) length = receive_block(wire,WIRE);
        else if (mode!=3) exit(2);
        return mode;
    }
    if (session==TX_COMPARE && !expected_bytes) {
        expected_bytes = receive_block(expected_row,sizeof expected_row);
        compare_query();
        return mode;
    }
    group = malloc(WIRE);
    if (!group) exit(7);
    U n;
    if (session==TX_COMPARE) {
        n = receive_block(group+9,sizeof expected_row);
        U k = single_key(group+9,n);
        if (k!=unpack(expected_row+21,4) || memcmp(group+34,expected_row+25,k)) exit(2);
        pack(group,4,1);
        group[4] = 7;
        pack(group+5,4,n);
        n += 9;
    } else {
        receive_bytes(h,16,0);
        if (unpack(h,8)!=token || unpack(h+8,8)!=seq) exit(10);
        n = receive_block(group,WIRE);
    }
    if (receive_bytes(h,1,1)) exit(2);
    transaction_start = wal_clock();
    before = seq;
    return begin_group(pinned ? TX_APPEND : TX_GROUP,n);
}

static int session_done, recovered_group;
static U finish_group(void);
static U finish_operation(U crc) {
    unsigned char part[4];
    pack(part,4,crc);
    group_crc = crc32(group_crc,part,4);
    boundary("tx-staged");
    if (group_left) return 0;
#ifdef NX_EMBEDDED
    // The pending input is owned by the handle across calls.
    if (!recovering && call.tx && !call.commit) {
        group=NULL;
        group_mode=0;
        return 0;
    }
#endif
    return finish_group();
}

static U finish_group(void) {
    if (++seq==0) return 6;
#ifdef NX_EMBEDDED
    if (call.image) return transient_prepare();
#endif
    if (recovering) {
        if (seq!=expected_end || group_crc!=expected_crc) return 2;
        ++replayed;
        recovered_group = 1;
    } else {
        if (session==TX_COMMIT) revalidate();
        mode = group_mode;
        length = group_bytes;
        memcpy(wire,group,length);
#ifdef NX_SQL
        if (branch_peer>=0) {
            // No deferred writes or log reservation on a private branch.
            // At rename both manifests, the full suffix and NWR5 coexist.
            // Encode the exact new manifest once, before granting admission.
            if (!active->length || !managed_wal || active->log_bytes ||
                other(active)->log_bytes || size<branch_limit) exit(2);
            seal_generation(active);
            U suffix=size-branch_limit;
            U peak=suffix+head_bytes+active->manifest_bytes+RECORD+length;
            if (peak>branch_budget) exit(6);
            int err=bk_branch_space(store,active->length+active->manifest_bytes+RECORD+length);
            if (err) exit(err);
        }
        sql_before_log();
#elif defined(NX_EMBEDDED)
        embedded_admit();
#else
        before_article_log();
#endif
        log_edit(group_crc);
#ifdef NX_EMBEDDED
        embedded_synced();
#else
        checkpoint();
        join_cut();
#endif
#ifdef NX_SQL
        sql_committed(token,seq);
#endif
        fprintf(stderr,"{\"committed\":%llu,\"token\":%llu,\"transaction_ns\":%llu}\n",
                seq,token,wal_clock()-transaction_start);
        session_done = 1;
    }
#ifdef NX_EMBEDDED
    if (recovering || !call.tx)
#endif
        free(group);
    group = NULL;
    group_mode = 0;
    return 0;
}
