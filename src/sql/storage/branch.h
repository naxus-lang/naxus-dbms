#include "pool.h"

typedef struct {
    BranchBase base;
    int status;
} BranchReady;

static _Noreturn void forced_preview(const char *error, const BranchBase *base);

static struct {
    pid_t worker;
    int pool;
    const BranchBase *base;
    Word until, growth, check;
    const char *error;
} watch;

// A stalled engine may inherit the pin socket when its worker dies. Check
// the worker without reaping it: its PID still identifies our private group.
static int guard_wait(int peer, int writing) {
    for (;;) {
        Word now=now_ms();
        if (now>=watch.until) { watch.error="PREVIEW_TIMEOUT"; return 0; }
        if (now>=watch.check) {
            siginfo_t info={0};
            if (!waitid(P_PID,watch.worker,&info,WEXITED|WNOHANG|WNOWAIT) &&
                info.si_pid==watch.worker && (info.si_code==CLD_EXITED ||
                info.si_code==CLD_KILLED || info.si_code==CLD_DUMPED))
                return 0;
            if (progress) {
                // Some Unix sockets report EOF as readable without POLLHUP.
                // Preserve pipelined bytes for the one-shot session to ignore.
                char byte;
                ssize_t n=recv(channel,&byte,1,MSG_PEEK|MSG_DONTWAIT);
                if (!n || (n<0 && errno!=EAGAIN && errno!=EWOULDBLOCK && errno!=EINTR))
                    return 0;
                int err=bk_branch_pressure(watch.base,watch.pool,watch.growth);
                if (err) { watch.error=err==6 ? "LIMIT_EXCEEDED" : "STORAGE_ERROR"; return 0; }
            }
            watch.check=now+CHECK_MS;
        }
        Word wake=watch.check<watch.until ? watch.check : watch.until;
        struct pollfd p[2]={{peer,writing ? POLLOUT : POLLIN,0},{channel,0,0}};
        int n=poll(p,progress ? 2 : 1,(int)(wake-now));
        if (n<0 && errno==EINTR) continue;
        if (n<0 || p[1].revents) return 0;
        if (p[0].revents) return 1;
    }
}

static void wait_branch(pid_t worker) {
    while (waitpid(worker,NULL,0)<0 && errno==EINTR) {}
}

#ifdef NX_FAULTS
// Exercise the worker's observed EPERM independently of the guard. Keep
// the real kernel assignment and membership checks on the successful path.
static int test_setpgid(pid_t pid, pid_t group) {
    const char *deny=getenv("NX_PREVIEW_DENY_GROUP");
    if (deny && !strcmp(deny,(!pid || pid==getpid()) ? "worker" : "guard")) {
        errno=EPERM;
        return -1;
    }
    return setpgid(pid,group);
}
#define setpgid test_setpgid
#endif

static _Noreturn void branch_guard(int peer, int pool, pid_t worker, Word until, Word growth) {
    BranchReady ready={0};
    // Only the guard assigns the group. Concurrent setpgid calls could
    // fail with EPERM in the worker before it received BranchReady.
    ready.status=(setpgid(worker,worker) || getpgid(worker)!=worker) ? 7 :
        bk_branch_pin(data_fd,db_token,&ready.base);
    if (!ready.status && progress) ready.status=bk_branch_pressure(&ready.base,pool,growth);
    if (ready.status) {
        bk_branch_unpin();
        retire_pool(pool);
        transfer(peer,&ready,sizeof ready,1);
        close(peer);
        close(channel);
        wait_branch(worker);
        _exit(1);
    }
    watch.worker=worker;
    watch.pool=pool;
    watch.base=&ready.base;
    watch.until=until;
    watch.growth=growth;
    int ok=transfer(peer,&ready,sizeof ready,1) && (!progress || !fcntl(peer,F_SETFL,O_NONBLOCK));
    while (ok && guard_wait(peer,0)) {
        ok=bk_branch_read(peer,&ready.base,growth,progress ? guard_wait : NULL);
        if (ok<0) { watch.error=ok==-6 ? "LIMIT_EXCEEDED" : "STORAGE_ERROR"; break; }
        if (ok==2) {
            if (progress) {
                int err=bk_branch_pressure(&ready.base,pool,growth);
                if (err) { watch.error=err==6 ? "LIMIT_EXCEEDED" : "STORAGE_ERROR"; break; }
            }
            bk_branch_unpin();
            BranchEnd end={.retired=retire_pool(pool)};
            close(pool);
            // A concurrent writer may prevent observation. Never replay the
            // source WAL or substitute the pinned generation for a missing one.
            BranchBase current={0};
            if (!bk_branch_pin(data_fd,db_token,&current) && current.seq>=ready.base.seq) {
                end.observed=1;
                end.seq=current.seq;
            }
            bk_branch_unpin();
            transfer(peer,&end,sizeof end,1);
            close(peer);
            close(channel);
            wait_branch(worker);
            _exit(0);
        }
    }
    // SIGSTOP, a blocked fsync and a dead coordinator need not cooperate.
    // The private tree is disposable, even if its WAL decision is unknown.
    kill(-worker,SIGKILL);
    bk_branch_unpin();
    wait_branch(worker);
    shutdown(peer,SHUT_WR);
    char discard[4096];
    ssize_t n;
    if (fcntl(peer,F_SETFL,0)) _exit(7);
    do n=read(peer,discard,sizeof discard); while (n>0 || (n<0 && errno==EINTR));
    close(peer);
    // EOF proves the last engine endpoint is closed. On I/O failure leave
    // the lease intact for a later exclusive recovery.
    if (!n) retire_pool(pool);
    close(pool);
    if (progress && watch.error) forced_preview(watch.error,&ready.base);
    _exit(0);
}

// After a failed attachment the caller must close the session. It must never
// resume execution against the source. The guard pins only AFTER the fork.
int sql_branch_enter(int pool, Word budget, Word growth, Word until, BranchBase *base) {
    if (isolated || tx!=IDLE || link_fd>=0 || format!=2 || !until ||
        !owned(pool,1) || !distinct_parent(pool) || !check_head()) return INTERNAL;
    if (flock(pool,LOCK_EX|LOCK_NB)) return errno==EWOULDBLOCK ? BUSY : INTERNAL;
    if (progress) {
        int err=bk_branch_space(pool,sizeof(BranchLease)+bk_branch_initial());
        if (err || now_ms()>=until) {
            if (!retire_pool(pool)) return INTERNAL;
            return err==6 ? LIMIT : INTERNAL;
        }
    }
    Word child;
    do arc4random_buf(&child,sizeof child); while (!child || child==db_token);
    int scratch=branch_claim(pool,child);
    if (scratch<0) return INTERNAL;
    int pair[2];
    struct timeval timeout={.tv_sec=5};
    if (socketpair(AF_UNIX,SOCK_STREAM,0,pair) ||
        setsockopt(pair[0],SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout) ||
        setsockopt(pair[0],SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout) ||
        setsockopt(pair[1],SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof timeout) ||
        setsockopt(pair[1],SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof timeout)) {
        retire_pool(pool);
        return INTERNAL;
    }
    pid_t pid=fork();
    if (pid<0) {
        retire_pool(pool);
        return INTERNAL;
    }
    if (pid) {
        close(pair[1]);
        branch_guard(pair[0],pool,pid,until,growth);
    }
    close(pair[0]);
    if (fchdir(scratch) || close(root_fd) || close(data_fd)) _exit(7);
    root_fd=-1;
    data_fd=scratch;
    db_token=child;
    isolated=1;
    BranchReady ready;
    if (!transfer(pair[1],&ready,sizeof ready,0)) return INTERNAL;
    if (ready.status) return ready.status==6 ? LIMIT : ready.status==9 ? BUSY : ready.status==10 ? CONFLICT : INTERNAL;
    // No branch I/O or engine fork until both sides see a private group.
    if (getpgrp()!=getpid()) _exit(7);
    *base=ready.base;
    return bk_branch_start(pair[1],base,child,budget) ? 0 : INTERNAL;
}

#ifdef NX_FAULTS
#undef setpgid
static void test_branch_recover(void) {
    const char *path=getenv("NX_SQL_BRANCH_TEST");
    if (!path || format!=2) return;
    int pool=branch_dir(AT_FDCWD,path);
    if (owned(pool,1) && distinct_parent(pool) && !flock(pool,LOCK_EX|LOCK_NB))
        branch_remove(pool,db_token);
    if (pool>=0) close(pool);
}

// Exercise unmodified SQL operations against a branch in a test build only.
// All paths and limits come from the test launcher, never from a client.
static int test_branch_request(void) {
    const char *path=getenv("NX_SQL_BRANCH_TEST"), *op=string_field(request,"op");
    if (!path || !op || strcmp(op,"test-branch")) return 0;
    int pool=branch_dir(AT_FDCWD,path);
    BranchBase base={0};
    int err=role!=3 ? DENIED : sql_branch_enter(pool,
        getenv("NX_BRANCH_SMALL") ? 1 : BRANCH_BYTES,
        getenv("NX_BRANCH_GROWTH") ? 0 : BRANCH_BYTES,
        now_ms()+(getenv("NX_BRANCH_SHORT") ? 500 : PREVIEW_MS),&base);
    Json *r=response("branch",err==BUSY ? "BUSY" : err==CONFLICT ? "RECOVERY_REQUIRED" :
                     err==DENIED ? "DENIED" : err ? "STORAGE_ERROR" : NULL);
    if (!err) {
        put(r,"metadataReads",json_object_new_uint64(base.metadata_reads));
        put(r,"nodeReads",json_object_new_uint64(base.node_reads));
        put(r,"source",json_object_new_uint64(base.token));
        put(r,"seq",json_object_new_uint64(base.seq));
        put(r,"limit",json_object_new_uint64(base.limit));
        put(r,"token",json_object_new_uint64(db_token));
        put(r,"guard",json_object_new_int(getppid()));
        put(r,"worker",json_object_new_int(getpid()));
    }
    json_object_put(request);
    if (!reply(r) || err) _exit(1);
    return 1;
}
#endif
