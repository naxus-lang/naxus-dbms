// Reserve physical blocks only. Logical EOF is the recovery boundary.
// Called on empty segments before first use or by their sole reset owner.
static U reserve_bytes, initial_reserve, initial_attempts, initial_errors;
typedef struct { U bytes, error, ns; } Reservation;

static Reservation reserve_log(int fd) {
    Reservation r = {0};
    if (!reserve_bytes) return r;
    U t = wal_clock();
#ifdef __APPLE__
    fstore_t plan = {.fst_flags=F_ALLOCATEALL, .fst_posmode=F_PEOFPOSMODE,
                     .fst_length=(off_t)reserve_bytes};
#endif
#ifdef NX_FAULTS
    if (getenv("NX_BULK_NO_RESERVE")) r.error = ENOSPC;
    else
#endif
#ifdef __linux__
    if (fallocate(fd,FALLOC_FL_KEEP_SIZE,0,reserve_bytes)) r.error = errno;
    else r.bytes = reserve_bytes;
#else
    if (fcntl(fd,F_PREALLOCATE,&plan) < 0) r.error = errno;
    else r.bytes = (U)plan.fst_bytesalloc;
#endif
    struct stat st;
    if (fstat(fd,&st) || st.st_size != 0) _exit(7);
    r.ns = wal_clock()-t;
    return r;
}
