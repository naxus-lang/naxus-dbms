// Use the scoped engine in its own translation unit. The SQL session lock
// protects this private mount. No KV handle can address its catalog.
#define NX_EMBEDDED_SQL 1
#include "../embedded/engine.c"
#include "tree.h"

static Resident *mounted;
static int tree_fd=-1;
static int building;
extern int naxus_run(double *);
U esql_page_rows(void) { return building ? 0 : PAGE_ROWS; }

static int invoke(void) {
    double code=0;
    if (naxus_run(&code)) return 7;
    if (code==0 || code==5 || code==6 || code==10 || code==9) return (int)code;
    return 7;
}

// The root lock belongs to the SQL session. The tree holds its own
// descriptor for data/ throughout recovery, normal use and close.
int esql_tree_new(unsigned mode,int data,int fresh,const unsigned char *initial,size_t bytes) {
    if (mounted || bytes>sizeof input) return 7;
    if (mode==SQL_PERSISTENT) {
        if (!reclaim_stage(data,KV_HEAD_STAGE,0)) return 7;
        int fd=fcntl(data,F_DUPFD_CLOEXEC,3);
        if (fd<0) return 7;
        Resident *r=calloc(1,sizeof *r);
        if (!r) { close(fd); return 7; }
        tree_fd=fd;
        pthread_mutex_lock(&execution);
        start_call(fd,r);
    } else if (!kv_transient(mode==SQL_TEMPORARY)) return 7;

    int error=0;
    if (fresh) {
        memcpy(input,initial,bytes);
        end=bytes;
        building=1;
        error=end_call(invoke());
        building=0;
        if (!error && tree_fd>=0) start_call(tree_fd,call.db);
    }
    // The first persistent mount replays and checkpoints WAL before
    // Catalog.reopen reads a single record, including after a server crash.
    if (!error && tree_fd>=0) error=end_call(invoke());
    if (!error && !call.db->live) error=7;
    if (error) {
        resident_close(call.db,tree_fd);
        tree_fd=-1;
    } else mounted=call.db;
    pthread_mutex_unlock(&execution);
    return error;
}

int esql_tree_close(void) {
    int error=mounted ? resident_close(mounted,tree_fd) : 0;
    mounted=NULL;
    tree_fd=-1;
    return error;
}

void esql_tree_version(U *identity,U *generation) {
    *identity=mounted->token;
    *generation=mounted->seq;
}

int esql_tree_page(const unsigned char *query,size_t bytes,
                   unsigned char **page,size_t *limit) {
    if (bytes>sizeof call.request) return 7;
    pthread_mutex_lock(&execution);
    start_call(tree_fd,mounted);
    call.operation=4;
    memcpy(call.request,query,bytes);
    call.bytes=bytes;
    int error=invoke();
    if (!error && !call.error) error=(int)validate_rows(0);
    unsigned char *data=NULL;
    if (!error && !call.error) {
        if (detach(call.response)) data=call.response;
        else error=7;
    }
    error=end_call(error);
    if (error) free(data);
    else {
        *page=data;
        *limit=call.received-2;
    }
    pthread_mutex_unlock(&execution);
    return error;
}

int esql_tree_apply(U identity,U generation,unsigned char *body,
                    size_t bytes,unsigned operations) {
    if (esql_is_preview()) return 7;
    // The SQL layer owns this ordered group until the synchronous call ends.
    Pending tx={.id=1,.token=identity,.seq=generation,.count=operations,
                .data=body,.bytes=bytes};
    pthread_mutex_lock(&execution);
    start_call(tree_fd,mounted);
    call.tx=&tx;
    call.commit=1;
    int error=invoke();
    if (!error && !call.ready && !call.admitted) error=7;
    error=end_call(error);
    if (error==8 && !call.admitted) error=7;
    if (tree_fd>=0 && !error) {
        // Exactly one group per NWE6 epoch. Drain synchronously so no
        // subsequent commit can depend on a KV continuation or dual head.
        Handle h={.fd=tree_fd,.db=mounted};
        if (flush_close(&h) || mounted->token!=identity || mounted->seq!=generation+1 ||
            mounted->saved[0].log_bytes || mounted->saved[1].log_bytes) error=8;
        KV_STOP("reply-before");
    }
    pthread_mutex_unlock(&execution);
    return error;
}
