// The application owns the handler and mask. Keep one signal pending through
// normal calls, a non-local failure, rollback and recovery on this thread.
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>

typedef unsigned long long U;
static sigset_t original, expected;
static struct sigaction prior;
static volatile sig_atomic_t delivered;
static int fault;

static void received(int signo) { delivered=signo; }

static void check(void) {
    sigset_t current, pending;
    struct sigaction action;
    if (pthread_sigmask(SIG_SETMASK,NULL,&current) || sigpending(&pending) ||
        sigaction(SIGUSR1,NULL,&action) || action.sa_handler!=received ||
        sigismember(&pending,SIGUSR1)!=1 || delivered) abort();
    for (int i=1;i<NSIG;i++)
        if (sigismember(&current,i)!=sigismember(&expected,i)) abort();
}

U mask_start(void) {
    struct sigaction action={0};
    action.sa_handler=received;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGUSR1,&action,&prior) || pthread_sigmask(SIG_SETMASK,NULL,&original)) abort();
    expected=original;
    sigaddset(&expected,SIGUSR1);
    sigdelset(&expected,SIGUSR2);
    if (pthread_sigmask(SIG_SETMASK,&expected,NULL) || pthread_kill(pthread_self(),SIGUSR1)) abort();
    check();
    return atoi(getenv("KV_MODE"));
}

void mask_check(void) {
    check();
    // Catch a restoration of an old mask captured at open or on another call.
    if (sigismember(&expected,SIGUSR2)) sigdelset(&expected,SIGUSR2);
    else sigaddset(&expected,SIGUSR2);
    if (pthread_sigmask(SIG_SETMASK,&expected,NULL)) abort();
}

U mask_inject(U kind) {
#ifdef NX_EMBEDDED_TEST
    fault=(int)kind;
    return 1;
#else
    (void)kind;
    return 0;
#endif
}

int host_interrupt(void) { int value=fault; fault=0; return value; }

void mask_done(void) {
    check();
    sigdelset(&expected,SIGUSR1);
    if (fault || pthread_sigmask(SIG_SETMASK,&expected,NULL) || delivered!=SIGUSR1 ||
        pthread_sigmask(SIG_SETMASK,&original,NULL) || sigaction(SIGUSR1,&prior,NULL)) abort();
}
