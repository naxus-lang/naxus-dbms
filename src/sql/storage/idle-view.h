// One optional view per authenticated session. A child has a fixed role.
// A writer must refresh these identities when it replaces tree.nxb.
#include "../../engine/snapshot/view-api.h"

static int reusable_view, parked_view, writer_view, writer_pinned;
static int next_head=-1;
// Only the session side can hold a provisional catalog. No row bytes or
// statement results may escape before the child confirms its generation.
static enum { VIEW_DIRECT, VIEW_PENDING, VIEW_REJECTED, VIEW_BROKEN } view_state;
static struct {
    int directory, data, head, log_dir;
    const char *name;
    struct stat root, nodes, logs, wal[2];
} view;

static int view_files(int a,int b) {
    return owned_info(view.head,0,&view.root) && owned_info(view.data,0,&view.nodes) &&
        owned_info(a,0,&view.wal[0]) && owned_info(b,0,&view.wal[1]) &&
        !view.wal[0].st_size && !view.wal[1].st_size;
}

// The head FD prevents inode reuse. Check the nodes and both empty logs
// as well: a writer can die after WAL admission and before publication.
void sql_view_open(int directory,int data,const char *name,int a,int b) {
    if (!reusable_view && !writer_view) return;
    view.directory=directory;
    view.data=data;
    view.name=name;
    view.head=openat(directory,"tree.nxb",O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
    // Both descriptors live only in this child. Resolve a and b relative
    // to the checked directory, never through a multi-component path.
    view.log_dir=openat(directory,"wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (!owned_info(view.log_dir,1,&view.logs) || !view_files(a,b)) {
        if (writer_view) _exit(7);
        reusable_view=0;
    }
}

static int view_matches(int parent,const char *name,const struct stat *saved) {
    struct stat s;
    if (fstatat(parent,name,&s,AT_SYMLINK_NOFOLLOW)) return 0;
    if (s.st_dev!=saved->st_dev || s.st_ino!=saved->st_ino ||
        s.st_size!=saved->st_size || s.st_nlink!=saved->st_nlink ||
        s.st_mode!=saved->st_mode || s.st_uid!=saved->st_uid) return 0;
#ifdef __APPLE__
    return s.st_mtimespec.tv_sec==saved->st_mtimespec.tv_sec &&
           s.st_mtimespec.tv_nsec==saved->st_mtimespec.tv_nsec &&
           s.st_ctimespec.tv_sec==saved->st_ctimespec.tv_sec &&
           s.st_ctimespec.tv_nsec==saved->st_ctimespec.tv_nsec;
#else
    return s.st_mtim.tv_sec==saved->st_mtim.tv_sec && s.st_mtim.tv_nsec==saved->st_mtim.tv_nsec &&
           s.st_ctim.tv_sec==saved->st_ctim.tv_sec && s.st_ctim.tv_nsec==saved->st_ctim.tv_nsec;
#endif
}

static int view_identity(void) {
    unsigned char h[12];
    ssize_t n;
    do n=pread(view.head,h,sizeof h,0); while (n<0 && errno==EINTR);
    return n==(ssize_t)sizeof h && head_format(h,0) && number(h+4,8)==db_token;
}

static int current_files(void) {
    // Validate all five names against their owned FDs and read the actual
    // header under the publication lock before pinning the snapshot.
    return view.name && view_matches(view.directory,"tree.nxb",&view.root) && view_identity() &&
        view_matches(view.directory,view.name,&view.nodes) &&
        view_matches(view.directory,"wal.d",&view.logs) &&
        view_matches(view.log_dir,"a",&view.wal[0]) &&
        view_matches(view.log_dir,"b",&view.wal[1]);
}

size_t sql_view_buffer(void) {
    return reusable_view && !writer_view && !isolated ? sizeof range_input : 0;
}
int sql_writer(void) { return writer_view; }
void sql_writer_forget(void) { view.name=NULL; }
int sql_writer_check(void) {
    if (!writer_view || isolated) _exit(7);
    if (current_files()) return 1;
    // Preserve the distinction between a broken layout and an intact
    // competing generation. Neither can be admitted to the old writer.
    if (!inspect_head(view.directory,0,0,&db_token)) _exit(7);
    return 0;
}
int sql_writer_pinned(void) { return writer_pinned; }
void sql_writer_deadline(Word until) { query_deadline=(QueryDeadline){.ms=until}; }

int sql_writer_pending(SqlRoot *root,int fd,int written) {
    // Before the cut the node file is unchanged. Keep the identity
    // verified by revalidate() and only refresh it after our own writes.
    if (!writer_view || !owned_info(fd,0,view.wal+root->index)) _exit(7);
    if (written && (!owned_info(view.data,0,&view.nodes) ||
                    (Word)view.nodes.st_size!=root->size)) _exit(7);
    root->root=view.root;
    root->nodes=view.nodes;
    root->logs=view.logs;
    root->record=view.wal[root->index];
    return view.log_dir;
}

int sql_latest_lock(int directory) {
    if (!reusable_view || writer_view || isolated) return -1;
    int logs=openat(directory,"wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (logs<0) return -1;
    if (!flock(logs,LOCK_SH|LOCK_NB)) return logs;
    close(logs);
    return -1;
}

// Pin first. The owner may already have published this head, or another
// writer may have recovered its log. In either case use the normal open.
int sql_latest_pin(int directory,int logs,const SqlRoot *root) {
    char nodes[32];
    snprintf(nodes,sizeof nodes,"nodes.%016llx",db_token);
    const char *segment=root->index ? "b" : "a";
    int data=openat(directory,nodes,O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
    int fd=openat(logs,segment,O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
    struct stat s;
    int ok=root->token==db_token && data>=0 && fd>=0 && !flock(data,LOCK_SH|LOCK_NB) &&
        owned_info(data,0,&s) && s.st_dev==root->nodes.st_dev && s.st_ino==root->nodes.st_ino &&
        owned_info(fd,0,&s) && s.st_dev==root->record.st_dev && s.st_ino==root->record.st_ino &&
        view_matches(directory,nodes,&root->nodes) && view_matches(directory,"wal.d",&root->logs) &&
        view_matches(logs,segment,&root->record) && view_matches(directory,"tree.nxb",&root->root) &&
        flock(fd,LOCK_SH|LOCK_NB)<0 && errno==EWOULDBLOCK;
    if (fd>=0) close(fd);
    if (!ok) {
        if (data>=0) close(data);
        return -1;
    }
    reusable_view=0;
    return data;
}

// Only a promoted writer owns an open view. Recovery precedes sql_view_open.
// A failed publication terminates the worker and drops both descriptors.
int sql_writer_hold(int head) {
    if (!writer_view || !view.name) return 0;
    if (next_head>=0 || fcntl(head,F_SETFD,FD_CLOEXEC)) _exit(7);
    next_head=head;
    return 1;
}

// The lock still covers the rename and WAL retirement. The log directory
// stays pinned. Verify the names of the retained FDs before acknowledging.
void sql_writer_refresh(int a,int b) {
    if (next_head<0 || close(view.head)) _exit(7);
    view.head=next_head;
    next_head=-1;
    if (!view_files(a,b) || !view_matches(view.directory,"tree.nxb",&view.root) ||
        !view_matches(view.directory,"wal.d",&view.logs) || !view_identity()) _exit(7);
    query_deadline=(QueryDeadline){0};
}

static int pin_current_view(void) {
    if (flock(view.directory,LOCK_EX|LOCK_NB)) return 0;
    int current=current_files();
    if (current && writer_view) {
        // Probe for older readers again on every resume, before choosing
        // between free extents and append-only placement for the next group.
        writer_pinned=flock(view.data,LOCK_EX|LOCK_NB)!=0;
        if (writer_pinned && errno!=EWOULDBLOCK) current=0;
    }
    if (current && flock(view.data,LOCK_SH|LOCK_NB)) current=0;
    if (flock(view.directory,LOCK_UN)) _exit(7);
    return current;
}

// Complete the unpin before acknowledging either a view end or a commit.
static void release_view_pin(void) {
    if (flock(view.data,LOCK_UN)) _exit(7);
#ifdef NX_FAULTS
    const char *path=getenv(writer_view ? "NX_SQL_WRITER_TRACE" : "NX_SQL_VIEW_TRACE");
    if (path) {
        FILE *trace=fopen(path,"a");
        if (!trace || fprintf(trace,"%ld\n",(long)getpid())<0 || fclose(trace)) _exit(7);
    }
#endif
}

// Only a revalidated read-only view may append this release marker.
// Use the COPY stream itself so it cannot overtake the final row.
void sql_end_read(void) {
    if (!reusable_view || writer_view || isolated) _exit(7);
    release_view_pin();
    if (fputc(VIEW_PARK,stdout)==EOF) _exit(7);
}

// The session waits for a reply after each request. A bare RESUME has
// no length or payload, so the first read must never wait for a full frame.
static int read_resume(unsigned char *request,size_t *body) {
    ssize_t n;
    do n=read(STDIN_FILENO,request,VIEW_REQUEST); while (n<0 && errno==EINTR);
    if (n<0) _exit(7);
    if (!n) return 0;
    int event=request[0];
    if (event==VIEW_RESUME || (writer_view && (event==VIEW_EDIT || event==VIEW_BEGIN))) {
        if (n!=1) _exit(7);
        *body=0;
        return event;
    }
    // A parked writer can also receive the compact primary point. The
    // engine must still resume and pin before answering this first read.
    if (writer_view && event==VIEW_WRITER_POINT) {
        if (n>10 || (n<10 && !transfer(STDIN_FILENO,request+n,10-n,0))) _exit(7);
        *body=9;
        return event;
    }
    if (writer_view) {
        if (event!=VIEW_EDIT_RANGE) _exit(7);
    } else if (event!=VIEW_RANGE && event!=VIEW_LAST_POINT && event!=VIEW_LAST_RANGE &&
               event!=VIEW_FOLLOW && event!=VIEW_CHAIN) _exit(7);
    if (n<5) {
        if (!transfer(STDIN_FILENO,request+n,5-n,0)) _exit(7);
        n=5;
    }
    size_t bytes=number(request+1,4), have=(size_t)n-5;
    if (bytes<31+2 || bytes>VIEW_REQUEST-5 || have>bytes ||
        (event==VIEW_FOLLOW && bytes!=VIEW_FOLLOW_BYTES) ||
        (event==VIEW_CHAIN && bytes!=VIEW_CHAIN_BYTES) ||
        ((event==VIEW_LAST_POINT || event==VIEW_LAST_RANGE) && bytes!=31+2*9)) _exit(7);
    if (have<bytes && !transfer(STDIN_FILENO,request+n,bytes-have,0)) _exit(7);
    *body=bytes;
    return event;
}

// The previous reply may already have acknowledged the unpin. Always
// require a new resume before serving another command.
static int share_park(unsigned char event);
int sql_view_pause(int released,unsigned char *request,size_t *body) {
    int reusable=reusable_view || writer_view;
    unsigned char event=reusable ? VIEW_PARK : VIEW_STALE;
    if (released) {
        if (!reusable) _exit(7);
    } else {
        if (reusable) release_view_pin();
        if (!share_park(event) && !transfer(1,&event,1,1)) _exit(7);
    }
    if (!reusable) return 0;
    if (writer_view) sql_writer_idle();
    return read_resume(request,body);
}

int sql_view_resume(int event) {
    int current=pin_current_view();
#ifdef NX_FAULTS
    const char *trace=getenv(writer_view ? "NX_SQL_EDIT_TRACE" : "NX_SQL_RESUME_TRACE");
    if (trace) {
        FILE *file=fopen(trace,"a");
        if (!file || fprintf(file,"%s %s\n",event==VIEW_RANGE || event==VIEW_EDIT_RANGE ? "range" : "check",
                             current ? "current" : "stale")<0 || fclose(file)) _exit(7);
    }
#endif
    // The COPY header itself acknowledges a successful combined request.
    if (current && (event==VIEW_RANGE || event==VIEW_EDIT_RANGE)) return 1;
    unsigned char reply=current ? event : VIEW_STALE;
    if (!transfer(1,&reply,1,1)) _exit(7);
    return current;
}
