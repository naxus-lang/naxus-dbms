// Only the guard, its one-shot worker and that worker's engine share these
// two lock-free words. A killed worker cannot leave the guard waiting on a
// mutex. Never put SQL, credentials or handles into the shared mapping.
#include <stdatomic.h>
#include <sys/mman.h>

enum { PREVIEW_MS=300000, CHECK_MS=50 };
static unsigned requested_bytes, requested_ms;
typedef struct {
    _Atomic uint64_t counts;  // high bit: admitted, remaining bits: commits and statements
    _Atomic uint64_t location;
} PreviewProgress;
#define WAL_ADMITTED (UINT64_C(1)<<63)
static PreviewProgress *progress;

static int track_preview(void) {
    void *p=mmap(NULL,sizeof *progress,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANON,-1,0);
    if (p==MAP_FAILED) return 0;
    progress=p;
    atomic_init(&progress->counts,0);
    atomic_init(&progress->location,0);
    return atomic_is_lock_free(&progress->counts) && atomic_is_lock_free(&progress->location);
}
