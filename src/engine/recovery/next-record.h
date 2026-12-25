static U next_record(void) {
    unsigned char h[RECORD];
    while (active->log_bytes-log_pos >= RECORD) {
        read_at(active->fd,h,RECORD,log_pos);
        mode = unpack(h+4,4);
        before = unpack(h+16,8);
        expected_end = unpack(h+24,8);
        length = unpack(h+32,4);
        expected_crc = unpack(h+40,4);
        if (memcmp(h,record_type(),4) || unpack(h+44,4) != crc32(0,h,44) ||
            unpack(h+8,8) != token ||
            ((mode < 6 || mode > 8) && !(elastic && (mode==TX_GROUP || mode==TX_APPEND))) || length > WIRE ||
            length < 21 || expected_end <= before || expected_end-before > ARENA ||
            (managed_wal && expected_end-before!=1) ||
            (last_end && last_end != before)) exit(2);
        if (active->log_bytes-log_pos-RECORD < length) break;
        read_at(active->fd,wire,length,log_pos+RECORD);
        if (unpack(h+36,4) != crc32(0,wire,(uInt)length)) exit(2);
        log_pos += RECORD+length;
        last_end = expected_end;
        if (expected_end <= active->base) continue;
        if (before != position()) exit(2);
        if (mode==TX_GROUP || mode==TX_APPEND) {
            group = malloc(length);
            if (!group) exit(7);
            memcpy(group,wire,length);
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
