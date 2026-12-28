// The application, not the library, owns the process and these resources.
#include "embedded-sql/tree.h"
#include <stdio.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <malloc/malloc.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

typedef unsigned long long U;
static char cwd[PATH_MAX];
static struct stat original[3];
static struct sigaction prior;
static sigset_t saved, expected;
static int reserved, descriptors, fault;
static volatile sig_atomic_t delivered;

static void signal_received(int sig) { delivered=sig; }
static int open_count(void) {
    int count=0;
    for (int i=0;i<1024;i++) if (fcntl(i,F_GETFD)>=0) ++count;
    return count;
}

void probe_start(void) {
    if (!getcwd(cwd,sizeof cwd)) abort();
    for (int i=0;i<3;i++) if (fstat(i,&original[i])) abort();
    reserved=open("source",O_RDONLY);
    if (reserved<0) abort();
    descriptors=open_count();
    struct sigaction action={0};
    action.sa_handler=signal_received;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGUSR1,&action,&prior) || pthread_sigmask(SIG_SETMASK,NULL,&saved)) abort();
    expected=saved;
    sigaddset(&expected,SIGUSR1);
    if (pthread_sigmask(SIG_SETMASK,&expected,NULL) || pthread_kill(pthread_self(),SIGUSR1)) abort();
}

void probe_check(void) {
    char path[PATH_MAX], data[8];
    sigset_t mask, pending;
    struct sigaction action;
    if (!getcwd(path,sizeof path) || strcmp(path,cwd) || open_count()!=descriptors ||
        pread(reserved,data,8,0)!=8 || memcmp(data,"original",8) ||
        sigaction(SIGUSR1,NULL,&action) || action.sa_handler!=signal_received ||
        pthread_sigmask(SIG_SETMASK,NULL,&mask) || sigpending(&pending) ||
        !sigismember(&pending,SIGUSR1) || delivered) abort();
    for (int i=1;i<NSIG;i++) if (sigismember(&expected,i)!=sigismember(&mask,i)) abort();
    for (int i=0;i<3;i++) {
        struct stat st;
        if (fstat(i,&st) || st.st_dev!=original[i].st_dev || st.st_ino!=original[i].st_ino) abort();
    }
    if (waitpid(-1,NULL,WNOHANG)!=-1 || errno!=ECHILD) abort();
}

void probe_done(void) {
    probe_check();
    sigdelset(&expected,SIGUSR1);
    if (close(reserved) ||
        pthread_sigmask(SIG_SETMASK,&expected,NULL) || delivered!=SIGUSR1 ||
        pthread_sigmask(SIG_SETMASK,&saved,NULL) || sigaction(SIGUSR1,&prior,NULL)) abort();
}

U probe_fault(U kind) {
#ifdef NX_EMBEDDED_TEST
    fault=(int)kind;
    return 1;
#else
    (void)kind;
    return 0;
#endif
}
int host_interrupt(void) { return fault; }

typedef struct SqlCall SqlCall;
extern SqlCall *esql_enter(void);
extern void esql_leave(SqlCall *);
static SqlCall *held;
void probe_lock(void) { held=esql_enter(); }
void probe_unlock(void) { esql_leave(held); }

// Only the test host requests raw pages. The first five bytes must still
// be waiting on the host's stdin after every SQL call.
void probe_pages(void) {
    char bytes[5];
    if (read(0,bytes,5)!=5 || memcmp(bytes,"input",5)) abort();
    unsigned char n;
    while (read(0,&n,1)==1) {
        unsigned char request[256], *data=NULL;
        size_t end;
        if (read(0,request,n)!=n || esql_tree_page(request,n,&data,&end)) abort();
        for (size_t i=0;i<end+2;i++) printf("%02x",data[i]);
        puts("");
        fflush(stdout);
        free(data);
    }
}

// Only the test host can stop the process. Production builds have no hook.
#ifdef NX_EMBEDDED_STOP
static int selected(const char *name) {
    const char *point=getenv("TEST_SQL_STOP");
    return point && !strcmp(point,name);
}
int host_half(void) { return selected("wal-half"); }
void host_stop(const char *point) {
    if (selected("reject-head") && !strcmp(point,"wal-data")) fault=1;
    if (selected(point)) {
        kill(getpid(),SIGKILL);
        abort();
    }
}
#endif

void probe_hold(void) {
    char c;
    puts("ready");
    fflush(stdout);
    if (read(0,&c,1)!=1 || c!='X') abort();
}

// Only the test host drives another thread and pauses/kills its own process.
// The same application also runs without either fault instrumentation flag.
extern U esql_preview_ticket(U);
extern U esql_preview_cancel(U,U);
extern U esql_close(U);
extern U sql_launch(U);
static U trial_id,last_ticket,active;
static int trial_kind,stage,pages[3],fired;

void probe_trial(U id,U kind) {
    // Compare like calls after warming the host and libpthread.
    static size_t baseline;
    static unsigned samples;
    if (kind=='D') {
        malloc_statistics_t usage;
        malloc_zone_statistics(NULL,&usage);
        ++samples;
        if (samples==5) baseline=usage.size_in_use;
        if (samples>=20 && usage.size_in_use>baseline+65536) abort();
    }
    trial_id=id;
    trial_kind=(int)kind;
    fired=stage=0;
    memset(pages,0,sizeof pages);
    if (esql_preview_ticket(id) || esql_preview_cancel(id,last_ticket)!=35) abort();
}
void probe_trial_done(void) {
    if (esql_preview_ticket(trial_id) || esql_preview_cancel(trial_id,last_ticket)!=35) abort();
    trial_kind=0;
}

static void *interrupt_trial(void *arg) {
    (void)arg;
    U id=trial_id;
    if (esql_preview_ticket(id)!=active || esql_preview_ticket(id+1) ||
        esql_preview_cancel(id,last_ticket)!=35 || esql_preview_cancel(id+1,active)!=35 ||
        esql_close(id)!=8 || esql_preview_cancel(id,active)) abort();
    return NULL;
}

void host_preview(const char *point) {
#ifdef NX_EMBEDDED_STOP
    host_stop(point);
#endif
    if (!strcmp(point,"begin")) {
        active=esql_preview_ticket(trial_id);
        if (!active || active==last_ticket || esql_preview_cancel(trial_id,last_ticket)!=35) abort();
        // Exercise the two publication barriers even with a forged attempt.
        if (sql_launch(6)!=6 || esql_tree_apply(0,0,NULL,0,0)!=7) abort();
    }
    if (!strcmp(point,"diff")) stage=1;
    if (!strcmp(point,"details")) stage=2;
    if (!strcmp(point,"page")) ++pages[stage];
    int step=!strcmp(point,"step"),page=!strcmp(point,"page"),end=!strcmp(point,"finish");
    if (!fired && ((trial_kind=='C' && step) || (trial_kind=='F' && end) ||
                   (trial_kind=='S' && page && !stage && pages[0]==12) ||
                   (trial_kind=='D' && page && stage==1 && pages[1]==2) ||
                   (trial_kind=='A' && page && stage==2))) {
        pthread_t thread;
        fired=1;
        if (pthread_create(&thread,NULL,interrupt_trial,NULL) || pthread_join(thread,NULL)) abort();
    }
    if (trial_kind=='R' && stage==1 && page && pages[1]==2) fault=2;
    if (trial_kind=='T' && step) usleep(25000);
    if (trial_kind=='H' && stage==2 && page && !fired) {
        fired=1;
        probe_hold();
    }
    if (end) {
        if (trial_kind=='M') fprintf(stderr,"%d %d %d\n",pages[0],pages[1],pages[2]);
        last_ticket=active;
    }
}
