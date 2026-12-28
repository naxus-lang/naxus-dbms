// A single writer owns a contiguous sequence of durable SQL transactions.
// The shared slot is only for live SELECTs. Recovery uses the WAL alone.
#include <sys/select.h>
enum { SQL_BATCH_MAX=128 };
static int batch_edit, batch_fd=-1;
static U pending_seq;

static int sql_defer_batch(void) {
    if (!sql_writer() || !batch_edit || seq-active->base>=SQL_BATCH_MAX ||
        active->log_bytes>=CUT) return 0;
    // This child keeps the WAL descriptor locked until sql_release_batch().
    // The separate wal.d lock and the file checks still run for every root.
    U previous=batch_fd>=0 && batch_fd==active->fd && active->cut==pending_seq ? pending_seq : 0;
    if (!reserve_sql_slot(previous && previous+1==seq)) return 0;
    batch_fd=active->fd;
    active->cut=seq;
    active->limit=size;
    if (!share_sql_root(active,previous)) return 0;
    pending_seq=seq;
#ifdef NX_FAULTS
    if (seq-active->base==10) boundary("sql-batch-synced");
#endif
    boundary("sql-deferred");
    return 1;
}

// Refresh the node identity for readers arriving after the writes but
// before rename. Never expose a later, still unacknowledged transaction.
static void sql_batch_written(Generation *g) {
    if (pending_seq && pending_seq==g->cut && batch_fd==g->fd)
        (void)share_sql_root(g,0);
}

static void sql_release_batch(void) {
    if (batch_fd<0) return;
    U expected=pending_seq;
    if (expected) atomic_compare_exchange_strong(&latest->available,&expected,0);
    if (flock(batch_fd,LOCK_UN)) exit(7);
    pending_seq=0;
    batch_fd=-1;
}

static void sql_publish_batch(void) {
    if (sql_writer()) prepare_sql_head();
    checkpoint();
    join_cut();
    if (sql_writer()) {
        sql_writer_refresh(generations[0].fd,generations[1].fd);
        durable_seq=seq;
    }
    sql_release_batch();
}

// A different writer may already have replayed this WAL. Never install
// our overlay over a replacement head, WAL or data file.
void sql_writer_drain(void) {
    if (!pending_seq) return;
    U until=wal_clock()+20000000;
    while (flock(dir,LOCK_EX|LOCK_NB)) {
        if (errno!=EINTR && errno!=EWOULDBLOCK) exit(7);
        if (wal_clock()>=until) {
            // Leave the durable WAL for the next server open.
            sql_writer_forget();
            sql_release_batch();
            return;
        }
        struct timespec pause={0,250000};
        nanosleep(&pause,NULL);
    }
    if (sql_writer_check()) sql_publish_batch();
    else {
        sql_writer_forget();
        sql_release_batch();
    }
    if (flock(dir,LOCK_UN)) exit(7);
}

void sql_writer_idle(void) {
    if (!pending_seq) return;
    fd_set requests;
    FD_ZERO(&requests);
    FD_SET(STDIN_FILENO,&requests);
    int ms=2;
#ifdef NX_FAULTS
    ms=(int)setting("NX_SQL_IDLE_MS",ms,1000);
#endif
    // Only this process consumes fd 0. A readable EOF is also
    // handled by the normal session exit, which drains before close.
    struct timeval limit={ms/1000,(ms%1000)*1000};
    if (select(STDIN_FILENO+1,&requests,NULL,NULL,&limit)<=0) sql_writer_drain();
}
