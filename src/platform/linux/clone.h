static int clone_nodes(void) {
    // Legacy snapshots must stay private even on ext4 without reflinks.
    int next = openat(dir,nodes,O_RDWR|O_CREAT|O_EXCL|O_CLOEXEC,0600);
    if (next<0) return -1;
    off_t at = 0;
    for (;;) {
        ssize_t n = copy_file_range(store,&at,next,NULL,16*CHUNK,0);
        if (!n) break;
        if (n<0 && errno!=EINTR) {
            close(next);
            unlinkat(dir,nodes,0);
            return -1;
        }
    }
    new_nodes = 1;
    return next;
}
