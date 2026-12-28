// The host may cancel on another thread while the caller owns session.
// Only this tiny window is shared. A late ticket cannot cancel another run.
#include <stdatomic.h>

static pthread_mutex_t control=PTHREAD_MUTEX_INITIALIZER;
static uint64_t ticket,owner;
static atomic_int cancelled;

uint64_t esql_preview_ticket(uint64_t id) {
    pthread_mutex_lock(&control);
    uint64_t active=id && owner==id ? ticket : 0;
    pthread_mutex_unlock(&control);
    return active;
}

uint64_t esql_preview_cancel(uint64_t id,uint64_t number) {
    pthread_mutex_lock(&control);
    int valid=id && owner==id && ticket==number;
    if (valid) atomic_store(&cancelled,1);
    pthread_mutex_unlock(&control);
    return valid ? 0 : INVALID_HANDLE;
}

static void enable_cancel(uint64_t id) {
    pthread_mutex_lock(&control);
    ++ticket;
    owner=id;
    atomic_store(&cancelled,0);
    pthread_mutex_unlock(&control);
}

static int disable_cancel(void) {
    pthread_mutex_lock(&control);
    owner=0;
    int stopped=atomic_exchange(&cancelled,0);
    pthread_mutex_unlock(&control);
    return stopped;
}

int esql_is_preview(void) { return preview_deadline!=0; }
static int poll_client(void) {
    return esql_is_preview() && atomic_load(&cancelled) ? CANCELLED : 0;
}

#ifdef NX_EMBEDDED_TEST
extern void host_preview(const char *);
#define PREVIEW_POINT(point) host_preview(point)
#else
#define PREVIEW_POINT(point) ((void)0)
#endif
