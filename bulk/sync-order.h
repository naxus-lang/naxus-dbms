// Only the elastic writer and its checkpoint thread share this gate.
// Hold it for one fsync, never across join, data writes or publication.
#include <pthread.h>
#include <stdatomic.h>
static pthread_mutex_t sync_gate = PTHREAD_MUTEX_INITIALIZER;
static U sync_policy;
static atomic_uint in_sync;
static atomic_ullong collisions;
static _Thread_local U gate_ns, syscall_ns;

static U sync_clock(void) {
#ifdef __APPLE__
    return clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
#else
    return nanos();
#endif
}

static int syncfd(int fd) {
    U start = sync_clock();
    if (sync_policy && pthread_mutex_lock(&sync_gate)) _exit(7);
    if (atomic_fetch_add(&in_sync,1)) atomic_fetch_add(&collisions,1);
    U enter = sync_clock();
    int r;
    do r = fsync(fd); while (r < 0 && errno == EINTR);
    int saved = errno;
    syscall_ns = sync_clock()-enter;
    gate_ns = enter-start;
    atomic_fetch_sub(&in_sync,1);
    if (sync_policy && pthread_mutex_unlock(&sync_gate)) _exit(7);
    errno = saved;
    return r;
}
