// The directory serializes publication. A shared nodes lock protects all
// roots still being read, including roots held by optimistic writers.
enum { TX_VIEW=4, TX_APPLY, TX_COMMIT, TX_COMPARE };
static U session;
static int base_head = -1;

static void start_session(void) {
    if (session==TX_VIEW || session==TX_COMMIT) {
        if (session==TX_COMMIT) {
            base_head = open("tree.nxb",O_RDONLY|O_NOFOLLOW);
            if (base_head<0) exit(7);
        }
        if (flock(store,LOCK_SH|LOCK_NB) || flock(dir,LOCK_UN)) exit(7);
    }
    if (pinned) cursor = original;
    if (session==TX_COMPARE) parallel_points = 0;
}

static void revalidate(void) {
    if (flock(dir,LOCK_EX|LOCK_NB)) exit(errno==EWOULDBLOCK ? 9 : 7);
    struct stat base, now;
    if (fstat(base_head,&base) || stat("tree.nxb",&now) || close(base_head)) exit(7);
    if (base.st_dev!=now.st_dev || base.st_ino!=now.st_ino) exit(10);
    // Another writer may have died between logging and replacing the head.
    for (int i=0; i<2; ++i) {
        if (fstat(generations[i].fd,&now)) exit(7);
        if (now.st_size) exit(10);
    }
}
