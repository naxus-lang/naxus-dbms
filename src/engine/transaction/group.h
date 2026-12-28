// One bounded WAL record per transaction. Mode 11 retains append-only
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
#ifdef NX_SQL
    operation_input=group+group_at;
    // A mixed transaction or a later non-insert disqualifies the whole
    // generation. Never infer placement from the last operation alone.
    if (!recovering && !active->log_bytes && group_at==9)
        active->insert_only=branch_peer<0 && mode==6;
    if (recovering || mode!=6) active->insert_only=0;
#else
    memcpy(wire,group+group_at,length);
#endif
    group_at += length;
    --group_left;
    if (!group_left && group_at!=group_bytes) exit(2);
    return mode;
}

static U begin_group(U kind, U bytes) {
#if defined(NX_EMBEDDED) || defined(NX_SQL)
#ifdef NX_SQL
    if (frozen || (active->length && !recovering && (!sql_writer() || session!=TX_COMMIT))) exit(2);
    sql_overwrites_used=0;
#endif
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

#ifdef NX_SQL
#include "src/engine/transaction/sql-batch.h"
static void reset_command(void);
static int batch_begin, parked_after_reply, final_read;
static size_t range_prefix;
static int follow_interval, follow_point;
static unsigned char *point_output;
static size_t point_used;
static int slice_ready;
static unsigned char slice[4];
// The first point emits a COPY header (19 bytes), at most one complete
// tuple and the trailer. Copy the suffix only after storage checks pass.
static void capture_slice(const unsigned char *p,U n) {
    if (n<=19) return;
    U offset=unpack(wire+VIEW_POINT+VIEW_PREFIX+2,2);
    if (slice_ready || n!=unpack(wire+VIEW_POINT+VIEW_PREFIX,2) ||
        offset>n-4 || memcmp(p,wire+19,15) || unpack(p+15,4)!=n-19) exit(2);
    memcpy(slice,p+offset,4);
    slice_ready=1;
}

// Slot 1 is the length-prefixed last key validated by the tree reader.
// For a singleton that is also the first key. Reuse the COPY header and
// end marker, and carry the read pin through the second read.
static int continue_point(U rows) {
    int chain=follow_interval==VIEW_CHAIN;
    follow_interval=0;
    if (chain && rows!=(U)slice_ready) exit(2);
    if (rows!=1) return 0;
#ifdef NX_FAULTS
    const char *gate=getenv("NX_SQL_FOLLOW_GATE");
    if (gate) {
        int fd=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);
        if (fd<0 || close(fd)) _exit(7);
        for (int i=0;!access(gate,F_OK);++i) {
            if (i>=1000) _exit(7);
            usleep(10000);
        }
    }
#endif
    if (chain) {
        memcpy(wire+25,wire+VIEW_POINT,VIEW_PREFIX);
        memcpy(wire+30,slice,4);
        follow_point=VIEW_CHAIN;
    } else {
        const unsigned char *last=pages[1];
        if (unpack(last,4)!=14 || memcmp(last+4,wire+25,10)) exit(2);
        pack(wire+21,4,9);
        memcpy(wire+25,wire+VIEW_INTERVAL,VIEW_PREFIX);
        memcpy(wire+30,last+14,4);
        follow_point=VIEW_LAST_INDEX_ROW;
    }
    memcpy(wire+34,wire+21,13);
    pack(wire+47,2,65535);
    return 1;
}
// One outstanding request per writer pipe. Read at most the event
// and the fixed commit header, never payload before checking its length.
// The event lands just before the reserved length prefix of wire.
static int receive_view_event(unsigned char *event,int writer,size_t *have) {
    *have=0;
    if (!writer) return receive_bytes(event,1,1);
    ssize_t n;
    do n=read(STDIN_FILENO,wire-5,29); while (n<0 && errno==EINTR);
    if (n<0) exit(7);
    if (!n) return 0;
    *event=wire[-5];
    *have=(size_t)n-1;
    if (*have && (*event==VIEW_PARK || *event==3)) exit(2);
    return 1;
}

static U receive_writer_range(size_t got) {
    unsigned char *p=wire-4;
    if (got<4) {
        receive_bytes(p+got,4-got,0);
        got=4;
    }
    U n=unpack(p,4),have=got-4;
    if (n<33 || n>VIEW_REQUEST-5 || have>n) exit(2);
    if (have<n) {
        ssize_t k;
        do k=read(STDIN_FILENO,wire+have,VIEW_REQUEST-5-have); while (k<0 && errno==EINTR);
        if (k<0) exit(7);
        if (!k || have+(U)k>n) exit(2);
        have+=(U)k;
        if (have<n) receive_bytes(wire+have,n-have,0);
    }
    return n;
}

// Reconstruct both bounds for the ordinary COPY parser and row checks.
static U receive_writer_point(size_t have) {
    static const unsigned char header[19]="PGCOPY\n\377\r\n";
    unsigned char *key=wire-4;
    if (have>9) exit(2);
    if (have<9) receive_bytes(key+have,9-have,0);
    if (key[0]!=0x20 || !unpack(key+1,4)) exit(2);
    memcpy(wire+25,key,9);
    memcpy(wire,header,sizeof header);
    pack(wire+19,2,2);
    pack(wire+21,4,9);
    memcpy(wire+34,wire+21,13);
    pack(wire+47,2,65535);
    return VIEW_POINT;
}

static U receive_commit_header(U *until,size_t n) {
    unsigned char *buf=wire-4;
    if (n<24) {
        receive_bytes(buf+n,24-n,0);
        n=24;
    }
    *until=unpack(buf,8);
    if (unpack(buf+8,8)!=token || unpack(buf+16,8)!=seq) exit(10);
    if (n<28) receive_bytes(buf+n,28-n,0);
    U bytes=unpack(buf+24,4);
    if (bytes>WIRE) exit(6);
    return bytes;
}
static void resume_writer(void) {
    pinned=sql_writer_pinned();
    if (!active->length) cursor=pinned ? original : 0;
}
static void wait_between_statements(void) {
    // The worker owns only earlier committed data. Even BEGIN can be
    // answered entirely from the session's revalidated catalog.
    if (batch_begin && pending_seq) {
        sql_writer_idle();
        if (!pending_seq) reset_command();
    }
}
#endif
static U session_next(void) {
    unsigned char h[16];
#ifdef NX_SQL
    int continuing=0;
    size_t have=0;
    U payload=0;
#endif
    if (session==TX_VIEW) {
#ifdef NX_SQL
        if (follow_point) {
            if (parked_after_reply || final_read || sql_writer() || !sql_view_buffer()) exit(2);
            final_read=follow_point;
            follow_point=0;
            length=31+2*9;
            mode=4;
            return mode;
        }
        if (parked_after_reply) h[0]=VIEW_PARK;
        else {
            wait_between_statements();
            if (!receive_view_event(h,sql_writer(),&have)) return 0;
            // Keep the snapshot between an index or join lookup and its
            // last primary read. A join permits a missing primary row.
            if (h[0]==VIEW_LAST_INDEX_ROW || h[0]==VIEW_LAST_POINT) {
                if (sql_writer() || !sql_view_buffer()) exit(2);
                final_read=h[0];
                h[0]=4;
            }
        }
        while (h[0]==VIEW_PARK) {
            // Reuse the reserved prefix of frame. The COPY payload lands
            // at wire even when the initial read includes the whole request.
            _Static_assert(WIRE+5 >= VIEW_REQUEST, "room for a resumed range");
            size_t bytes=0;
            int event=sql_view_pause(parked_after_reply,wire-5,&bytes);
            parked_after_reply=0;
            int point=event==VIEW_WRITER_POINT;
            if (point) {
                if (!sql_writer() || bytes!=9) exit(2);
                bytes=receive_writer_point(bytes);
                event=VIEW_EDIT_RANGE;
            }
            if (event==VIEW_EDIT_RANGE) {
                // First COPY of an UPDATE. Keep the pin through validation
                // and commit, including any following index and row reads.
                if (!sql_writer() || !sql_view_resume(event)) return 0;
                resume_writer();
                batch_edit=1;
                batch_begin=final_read=0;
                if (point) {
                    // The session reads the pipe, including STALE above.
                    // Assemble a small reply once, with no shared wait.
                    if (point_output || follow_interval || branch_peer>=0 || recovering) exit(2);
                    point_output=sql_point_offer();
                    point_used=0;
                }
                length=bytes;
                mode=4;
                return mode;
            }
            if (event==VIEW_CHAIN) {
                if (sql_writer() || !sql_view_buffer() || bytes!=VIEW_CHAIN_BYTES ||
                    unpack(wire+21,4)!=9 || unpack(wire+34,4)!=9 ||
                    wire[25]!=0x20 || !unpack(wire+26,4) || memcmp(wire+25,wire+38,9) ||
                    wire[VIEW_POINT]!=0x20 || !unpack(wire+VIEW_POINT+1,4)) exit(2);
                U width=unpack(wire+VIEW_POINT+VIEW_PREFIX,2);
                U offset=unpack(wire+VIEW_POINT+VIEW_PREFIX+2,2);
                if (width<=19 || (offset!=11 && offset<19) || offset>width-4) exit(2);
                slice_ready=0;
                follow_interval=event;
                event=VIEW_RANGE;
                bytes=VIEW_POINT;
            } else if (event==VIEW_FOLLOW) {
                if (sql_writer() || !sql_view_buffer() || bytes!=VIEW_FOLLOW_BYTES ||
                    unpack(wire+21,4)!=14 || unpack(wire+39,4)!=14 ||
                    wire[25]!=0x30 || wire[30] || wire[VIEW_INTERVAL]!=0x20 ||
                    !unpack(wire+VIEW_INTERVAL+1,4) ||
                    memcmp(wire+25,wire+43,10) || unpack(wire+35,4) ||
                    unpack(wire+53,4)!=UINT32_MAX) exit(2);
                follow_interval=event;
                event=VIEW_RANGE;
                bytes=VIEW_INTERVAL;
            }
            if (event==VIEW_RANGE || event==VIEW_LAST_POINT || event==VIEW_LAST_RANGE) {
                // Even a stale view must consume the complete request first.
                if (!sql_view_resume(VIEW_RANGE)) return 0;
                final_read=event==VIEW_RANGE ? 0 : event;
                range_prefix=0;
                length=bytes;
                mode=4;
                return mode;
            }
            batch_edit=event==VIEW_EDIT;
            batch_begin=event==VIEW_BEGIN;
            if (!batch_edit && !batch_begin) sql_writer_drain();
            if (!event || !sql_view_resume(event)) return 0;
            wait_between_statements();
            if (!receive_view_event(h,sql_writer(),&have)) return 0;
            if (sql_writer()) resume_writer();
        }
        if (h[0]==VIEW_COMMIT || h[0]==VIEW_COMMIT_ROWS) {
            if (!sql_writer() || branch_peer>=0) exit(2);
            // BEGIN alone says nothing about DDL. Only a second row-only
            // transaction may extend the batch, after its own WAL sync.
            if (batch_begin) batch_edit=h[0]==VIEW_COMMIT_ROWS;
            batch_begin=0;
            U until;
            payload=receive_commit_header(&until,have);
            sql_writer_deadline(until);
            session=TX_COMMIT;
            continuing=1;
            goto read_transaction;
        }
        if (h[0]==VIEW_WRITER_POINT) {
            if (!sql_writer()) exit(2);
            length=receive_writer_point(have);
            if (point_output || final_read || follow_interval || branch_peer>=0 || recovering) exit(2);
            point_output=sql_point_offer();
            point_used=0;
            mode=4;
            return mode;
        }
#else
        if (!receive_bytes(h,1,1)) return 0;
#endif
        mode = h[0];
        if (mode==5) {
            // hint, publication, minimum score, inclusive lower and upper IDs
#ifdef NX_SQL
            if (have>11) exit(2);
            memcpy(h,wire-4,have);
            receive_bytes(h+have,11-have,0);
#else
            receive_bytes(h,11,0);
#endif
            memset(wire,0,18);
            memcpy(wire,h,3);
            memcpy(wire+6,h+3,4);
            memcpy(wire+14,h+7,4);
            length = 18;
        } else if (mode==4) {
#ifdef NX_SQL
            length=sql_writer() ? receive_writer_range(have) : receive_block(wire,WIRE);
#else
            length=receive_block(wire,WIRE);
#endif
#ifdef NX_SQL
            if (final_read && (length!=VIEW_POINT || unpack(wire+21,4)!=9 ||
                unpack(wire+34,4)!=9 || wire[25]!=0x20 || !unpack(wire+26,4) ||
                memcmp(wire+25,wire+38,9))) exit(2);
#endif
        } else if (mode!=3) exit(2);
        return mode;
    }
    if (session==TX_COMPARE && !expected_bytes) {
        expected_bytes = receive_block(expected_row,sizeof expected_row);
        compare_query();
        return mode;
    }
#ifdef NX_SQL
read_transaction:
#endif
#ifdef NX_SQL
    // The continuation already carries a validated byte count. Short
    // malformed groups still reach begin_group and its usual exit code.
    // No next request is read until all operations and log_edit finish.
    group = wire;
#else
    group = malloc(WIRE);
#endif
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
#ifdef NX_SQL
    } else if (continuing) {
        n=payload;
        receive_bytes(group,n,0);
#endif
    } else {
        receive_bytes(h,16,0);
        if (unpack(h,8)!=token || unpack(h+8,8)!=seq) exit(10);
        n = receive_block(group,WIRE);
    }
#ifdef NX_SQL
    // The bounded frame is complete. Only one commit can be outstanding.
    if (!continuing)
#endif
    if (receive_bytes(h,1,1)) exit(2);
#ifdef NX_SQL
    if (!continuing)
#endif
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
#ifdef NX_SQL
    operation_input=NULL;
#endif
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
        if (group!=wire) memcpy(wire,group,length);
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
#ifdef NX_EMBEDDED_SQL
        // Embedded SQL publishes each group independently of the KV epochs.
        if (active->log_bytes || other(active)->log_bytes || kv_head.stride ||
            seq!=kv_head.seq+1) exit(2);
        extern int esql_log_status(void);
        int status=esql_log_status();
        if (status) exit(status);
#endif
        embedded_admit();
#else
        before_article_log();
#endif
        log_edit(group_crc);
#ifdef NX_EMBEDDED
        embedded_synced();
#elif defined(NX_SQL)
        if (!sql_defer_batch()) sql_publish_batch();
#else
        checkpoint();
        join_cut();
#endif
#ifdef NX_SQL
        if (sql_writer()) {
            if (flock(dir,LOCK_UN)) exit(7);
            session=TX_VIEW;
            parked_after_reply=1;
        }
        sql_committed(token,seq);
#endif
        // A promoted SQL writer has acknowledged through the private
        // pipe and its diagnostic stream points to /dev/null.
        if (session!=TX_VIEW) {
            fprintf(stderr,"{\"committed\":%llu,\"token\":%llu,\"transaction_ns\":%llu}\n",
                    seq,token,wal_clock()-transaction_start);
            session_done = 1;
        }
    }
#ifdef NX_SQL
    if (group!=wire)
#elif defined(NX_EMBEDDED)
    if (recovering || !call.tx)
#endif
        free(group);
    group = NULL;
    group_mode = 0;
    return 0;
}
