static void decode_record(const unsigned char *h,U offset,U prior) {
    (void)offset;
    mode = unpack(h+4,4);
    before = unpack(h+16,8);
    expected_end = unpack(h+24,8);
    length = unpack(h+32,4);
    expected_crc = unpack(h+40,4);
    const char *format=record_type();
#if defined(NX_SQL)
    if (!memcmp(h,"NWS6",4)) {
        if (branch_peer>=0 || (mode!=TX_GROUP && mode!=TX_APPEND)) exit(2);
        format="NWS6";
    } else if (offset && (mode==TX_GROUP || mode==TX_APPEND)) exit(2);
#elif defined(NX_EMBEDDED_SQL)
    if (!memcmp(h,"NWE6",4)) format="NWE6";
    if (offset || (mode!=TX_GROUP && mode!=TX_APPEND)) exit(2);
#elif defined(NX_EMBEDDED)
    if (offset && (mode==TX_GROUP || mode==TX_APPEND)) format="NXK6";
#endif
    if (memcmp(h,format,4) || unpack(h+44,4) != crc32(0,h,44) ||
        unpack(h+8,8) != token ||
        ((mode < 6 || mode > 8) && !(elastic && (mode==TX_GROUP || mode==TX_APPEND))) || length > WIRE ||
        length < 21 || expected_end <= before || expected_end-before > ARENA ||
        (managed_wal && expected_end-before!=1) ||
        (prior && prior != before)) exit(2);
}

#if defined(NX_EMBEDDED) || defined(NX_SQL)
// A second segment can depend on pages retired by the first. Check both
// chains before truncating the suffix or publishing any intermediate root.
// Only the youngest segment can end with an incomplete append.
static void check_epochs(Generation *first) {
    U prior=0;
    for (int i=0;i<2;i++) {
        Generation *g=i ? other(first) : first;
        U pos=0, base=0;
        int grouped=0;
#if defined(NX_SQL) || defined(NX_EMBEDDED_SQL)
        // Even an incomplete first header can identify a foreign owner.
        if (g->log_bytes>=4 && g->log_bytes<RECORD) {
            unsigned char tag[4];
            read_at(g->fd,tag,4,0);
#ifdef NX_SQL
            if (!memcmp(tag,"NWE6",4)) exit(2);
#else
            if (!memcmp(tag,"NWS6",4)) exit(2);
#endif
        }
#endif
#ifdef NX_SQL
        int batch=0;
        U records=0;
#endif
        while (g->log_bytes-pos>=RECORD) {
            unsigned char h[RECORD];
            read_at(g->fd,h,RECORD,pos);
            decode_record(h,pos,prior);
#ifdef NX_SQL
            if (!pos) batch=!memcmp(h,"NWS6",4);
            if (batch) {
                if (memcmp(h,"NWS6",4) || ++records>SQL_BATCH_MAX || other(g)->log_bytes) exit(2);
            } else if (pos && grouped) exit(2);
#endif
            if (!pos) {
                base=before;
                grouped=mode==TX_GROUP || mode==TX_APPEND;
                if (!prior && base>durable_seq) exit(2);
            } else if (grouped!=(mode==TX_GROUP || mode==TX_APPEND)) exit(2);
            if (g->log_bytes-pos-RECORD<length) break;
            read_at(g->fd,wire,length,pos+RECORD);
            if (unpack(h+36,4)!=crc32(0,wire,(uInt)length)) exit(2);
            pos+=RECORD+length;
            prior=expected_end;
        }
        if (!i && other(first)->log_bytes && pos!=g->log_bytes) exit(2);
#ifdef NX_EMBEDDED
        // One good slot alone is not permission to roll back to an older
        // root. The overwritten epoch must be replayable in its entirety.
        if (!i && kv_head.damaged && (!grouped || base!=durable_seq || !pos || pos!=g->log_bytes))
            exit(2);
#endif
        // A published checkpoint must fall on a segment boundary.
        if (pos && base<durable_seq && prior!=durable_seq) exit(2);
    }
}
#endif

static U next_record(void) {
    unsigned char h[RECORD];
    while (active->log_bytes-log_pos >= RECORD) {
        read_at(active->fd,h,RECORD,log_pos);
        decode_record(h,log_pos,last_end);
        if (active->log_bytes-log_pos-RECORD < length) break;
        read_at(active->fd,wire,length,log_pos+RECORD);
        if (unpack(h+36,4) != crc32(0,wire,(uInt)length)) exit(2);
        log_pos += RECORD+length;
        last_end = expected_end;
        if (expected_end <= active->base) continue;
        if (before != position()) exit(2);
        if (mode==TX_GROUP || mode==TX_APPEND) {
#ifdef NX_SQL
            // The next record is fetched only after the last operation.
            group = wire;
#else
            group = malloc(length);
            if (!group) exit(7);
            memcpy(group,wire,length);
#endif
            return begin_group(mode,length);
        }
        return mode;
    }
    // Discard a torn last record or an already-published generation.
    if (!active->length && log_pos && last_end != position()) exit(2);
    if (!active->length) log_pos = 0;
    if (log_pos != active->log_bytes) {
        if (ftruncate(active->fd,log_pos) || syncfd(active->fd)) exit(7);
        active->log_bytes = log_pos;
    }
    return 0;
}
