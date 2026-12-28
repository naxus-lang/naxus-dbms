// One optional helper per promoted SQL writer, created after fork. It can
// only create an empty file, never write, sync, rename or admit a group.
// Its lifetime ends with the engine child. No work remains while parked.
static struct {
    pthread_mutex_t lock;
    pthread_cond_t change;
    enum { HEAD_IDLE, HEAD_START, HEAD_DONE } state;
    int started, fd;
} head_job={.lock=PTHREAD_MUTEX_INITIALIZER,.change=PTHREAD_COND_INITIALIZER};

static void *create_head_worker(void *unused) {
    (void)unused;
    if (pthread_mutex_lock(&head_job.lock)) _exit(7);
    for (;;) {
        while (head_job.state!=HEAD_START)
            if (pthread_cond_wait(&head_job.change,&head_job.lock)) _exit(7);
        head_job.fd=create_sql_head();
        head_job.state=HEAD_DONE;
        if (pthread_cond_signal(&head_job.change)) _exit(7);
    }
}

// Called with the publication lock held, after WAL sync. The thread
// owns temp until take_sql_head. On startup failure use the serial path.
static void prepare_sql_head(void) {
    if (!head_job.started) {
        pthread_t thread;
        if (pthread_create(&thread,NULL,create_head_worker,NULL)) return;
        if (pthread_detach(thread)) _exit(7);
        head_job.started=1;
    }
    if (pthread_mutex_lock(&head_job.lock) || head_job.state!=HEAD_IDLE) _exit(7);
    head_job.state=HEAD_START;
    if (pthread_cond_signal(&head_job.change) || pthread_mutex_unlock(&head_job.lock)) _exit(7);
}

static int take_sql_head(void) {
    if (!head_job.started) return create_sql_head();
    if (pthread_mutex_lock(&head_job.lock)) _exit(7);
    while (head_job.state==HEAD_START)
        if (pthread_cond_wait(&head_job.change,&head_job.lock)) _exit(7);
    if (head_job.state!=HEAD_DONE) _exit(7);
    int fd=head_job.fd;
    head_job.state=HEAD_IDLE;
    if (pthread_mutex_unlock(&head_job.lock)) _exit(7);
    boundary("sql-head-created");
    return fd;
}
