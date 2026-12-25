// Insert policy. The WAL owner enforces the hard recovery limits.
static int defer_insert(U staged, U folded, U logged) {
    return staged < 96*CHUNK && logged < 32*CHUNK &&
           staged + folded < 192*CHUNK;
}

// Start and drain dirty data before competing for the fsync gate. This
// Linux hint never replaces the final fsync or the durable head publish.
static U prepare_insert_sync(int fd) {
#ifdef __linux__
    U start = wal_clock();
    int rc;
    do rc = sync_file_range(fd,0,0,SYNC_FILE_RANGE_WRITE|SYNC_FILE_RANGE_WAIT_AFTER);
    while (rc<0 && errno==EINTR);
    if (rc<0 && errno!=ENOSYS && errno!=EOPNOTSUPP && errno!=EINVAL) _exit(7);
    return wal_clock()-start;
#else
    (void)fd;
    return 0;
#endif
}
