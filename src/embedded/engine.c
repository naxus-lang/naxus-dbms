#include "scope.h"
#include "rename.h"

// Scope the standalone engine's POSIX calls to the locked directory.
// These substitutions apply only inside this translation unit.
#define NX_EMBEDDED 1
#define exit fail
#define _exit fail
#define malloc(n) resize(NULL,n)
#define realloc resize
#define calloc zeroes
#define free release
#define open(name,flags,...) scoped_open(call.root,name,flags)
#define openat(d,name,flags,...) scoped_open(d,name,flags)
#define close(fd) close(forget(fd))
#define dup(fd) track(fcntl(fd,F_DUPFD_CLOEXEC,3))
#define fdopen stream_open
#define fclose stream_close
#define unlink(name) unlinkat(call.root,name,0)
#define lstat(name,st) fstatat(call.root,name,st,AT_SYMLINK_NOFOLLOW)
#define stat(name,st) fstatat(call.root,name,st,AT_SYMLINK_NOFOLLOW)
#define rename scoped_rename
#define mkstemp(name) temporary(name,0)
#define mkdtemp(name) (temporary(name,1)==0)
#define fprintf quiet
#define getenv option
#include "src/platform/common/io.c"
#undef open
#undef openat
#undef close
#undef dup
#undef free
#undef calloc
#undef malloc
#undef realloc
#undef fdopen
#undef fclose
#undef stat
#undef lstat
#undef rename
#undef unlink
#undef mkstemp
#undef mkdtemp
#undef exit
#undef _exit
#undef getenv
#undef fprintf
#include "guards.h"
#include "transient.h"
#include "resident.h"

static Word embedded_next(void) {
    if (!call.image && !call.db->live) resident_loaded();
    Pending *tx=call.tx;
    if (tx && tx->id && !call.applied) {
        call.applied=1;
        if (tx->token!=token || tx->seq!=seq) fail(10);
        if (tx->count) {
            Preview *p=&call.db->preview;
            transaction_start=wal_clock();
            before=seq;
            group=tx->data;
            U kind=pinned ? TX_APPEND : TX_GROUP;
            if (!p->operations) return begin_group(kind,tx->bytes);
            if (p->operations>tx->count || p->input_bytes>tx->bytes) fail(2);
            group_mode=kind;
            group_bytes=tx->bytes;
            group_at=p->input_bytes;
            group_left=tx->count-p->operations;
            if (group_left) return group_next();
            if (group_at!=group_bytes) fail(2);
            if (call.commit) {
                U error=finish_group();
                if (error) fail((int)error);
                return 0;
            }
            group=NULL;
            group_mode=0;
        }
    }
    if (!call.operation) return 0;
    mode=call.operation;
    call.operation=0;
    if (mode==4) {
        length=call.bytes;
        memcpy(wire,call.request,length);
        return mode;
    }
    // Use the same group body, even for a single mutation.
    group=resize(NULL,9+call.bytes);
    if (!group) fail(7);
    pack(group,4,1);
    group[4]=(unsigned char)mode;
    pack(group+5,4,call.bytes);
    memcpy(group+9,call.request,call.bytes);
    transaction_start=wal_clock();
    before=seq;
    return begin_group(pinned ? TX_APPEND : TX_GROUP,9+call.bytes);
}

// Handles keep directory ownership across invocations. An old ID never
// authorizes access to a new DB that happens to reuse its file descriptor.
typedef struct Handle {
    U id;
    int fd, uncertain;
    Resident *db;
    Pending tx;
    struct Handle *next;
} Handle;
static Handle *handles;
static U next_id;
static _Thread_local int open_error;
static const unsigned char header[19]="PGCOPY\n\377\r\n";

static void start_call(int fd,Resident *db) {
    // kv_request fills each byte of the request before dispatch.
    memset(&call,0,offsetof(struct Invocation,request));
    call.root=fd;
    call.db=db;
    call.image=db->image;
    for (int i=0;i<16;i++) call.files[i]=-1;
    begin=end=window=available=next_read=0;
    store=dir=pair_fd=base_head=-1;
    sink=NULL;
    new_nodes=pending=appending=0;
    nodes[0]=previous[0]=0;
    size=token=head_bytes=reads=transferred=0;
    recycling=pinned=wal_enabled=managed_wal=compact_wal=0;
    durable_seq=committed=reclaimed=retired=free_bytes=added=0;
    article_index=pair_stride=pair_damaged=0;
    kv_head=(KVHead){0};
    holes=NULL;
    count=capacity=original=cursor=0;
    minimum=32768;
    group_enabled=group_used=group_cursor=used=slack=0;
    memset(footer_bytes,0,sizeof footer_bytes);
    memset(pages[2],0,120); // footer and TreeReader control fields
    memset(generations,0,sizeof generations);
    active=frozen=NULL;
    memset(pools,0,sizeof pools);
    cache_budget=age=seq=branch_used=folded=generation_folded=0;
    slots=NULL;
    group_start=0;
    memset(bins,0,sizeof bins);
    used_slots=slot_capacity=0;
    length=consumed=mode=before=replayed=log_pos=last_end=0;
    recovering=second=session=session_done=recovered_group=0;
    group=NULL;
    group_bytes=group_left=group_mode=group_crc=queued=0;
}

static void trim_arenas(Resident *r) {
    // Do not pin a large recovery or bulk allocation on a small DB.
    for (int i=0;i<2;i++) if (!r->saved[i].length && r->arena[i].capacity>CHUNK &&
                               !(i==r->turn && r->preview.operations)) {
        free(r->arena[i].data);
        r->arena[i]=(Arena){0};
    }
}

static int end_call(int status) {
    if (call.error) status=call.error;
    // Failed replay is never a duplicate or a missing application key.
    if (recovering && (status==5 || status==10 || status==11)) status=2;
    if (call.stream && fclose(call.stream)) status=7;
    for (int i=0;i<16;i++)
        if (call.files[i]>=0 && close(call.files[i])) status=7;
    if (!status && call.ready) status=transient_publish();
    Resident *r=call.db;
    if (call.maintaining) {
        // A partially advanced checkpoint must be reloaded from disk.
        resident_drop(r);
        status=7;
    }
    if (!status && (call.ready || call.admitted)) {
        status=resident_save(r);
        if (!status) {
            publish_replacements(&r->preview);
            r->live=1;
        }
    } else if (call.preview && (!status || (status==11 && call.missing))) {
        if (save_preview(&r->preview)) status=7;
    }
    if (call.tx && (call.commit || (status && !(status==11 && call.missing))))
        discard_preview(&r->preview);
    if (status && status!=11 && call.value_mode) invalidate_values(r);
    if (r->index && pools[0].sets) r->index->age=age;
    trim_arenas(r);
    discard();
    for (int i=0;i<32;i++) free(call.objects[i]);
    return status && call.admitted ? 8 : status;
}

static Handle *lookup(U id) {
    for (Handle *h=handles;h;h=h->next) if (h->id==id) return h;
    return NULL;
}

// Only initialize a newly created private directory. Existing SQL or raw
// bulk trees must never be mistaken for embedded stores.
static int marker(int fd,int create) {
    const char magic[]="NXKV1";
    int f=openat(fd,create ? KV_HEAD_STAGE : "KV_FORMAT",O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK|
                 (create ? O_CREAT|O_EXCL|O_WRONLY : O_RDONLY),0600);
    if (f<0) return 0;
    char bytes[sizeof magic];
    struct stat st;
    int ok=!fstat(f,&st) && S_ISREG(st.st_mode) && st.st_nlink==1 &&
        st.st_uid==geteuid() && !(st.st_mode&077);
    if (ok && create) {
        struct stat parent;
        ok=!fstat(fd,&parent) && claim(f,0,stage_tag,parent.st_ino) &&
           write(f,magic,5)==5 && !fsync(f);
        KV_STOP("format-ready");
        if (ok) ok=!renameatx_np(fd,KV_HEAD_STAGE,fd,"KV_FORMAT",RENAME_EXCL);
    }
    else if (ok) ok=read(f,bytes,sizeof bytes)==5 && !memcmp(bytes,magic,5);
    return !close(f) && ok;
}

// This SDK's C ABI exposes scalar arguments. Staging belongs to the
// calling thread until it acquires the execution lock.
static _Thread_local unsigned char staging[256+65536];
static _Thread_local char path[4096];
static _Thread_local size_t path_bytes;
void kv_put(U i,U byte) { if (i<sizeof staging) staging[i]=(unsigned char)byte; }
void kv_path(U c) {
    if (!c || c>0x10ffff || (c>=0xd800 && c<=0xdfff) || path_bytes>sizeof path-5) {
        path_bytes=sizeof path;
        return;
    }
    int rest=c<128 ? 0 : c<2048 ? 1 : c<65536 ? 2 : 3;
    unsigned char prefix[]={0,192,224,240};
    path[path_bytes++]=(char)(prefix[rest] | (c>>(6*rest)));
    while (rest) { --rest; path[path_bytes++]=(char)(128|((c>>(6*rest))&63)); }
}
static void empty_tree(void) {
    memcpy(input,header,19);
    pack(input+19,2,65535);
    end=21;
}

U kv_transient(U temporary_file) {
    open_error=7;
    Transient *image=calloc(1,sizeof *image);
    if (!image) return 0;
    image->fd=-1;
    if (temporary_file && (image->fd=anonymous_file())<0) {
        free(image);
        return 0;
    }
    Resident *db=calloc(1,sizeof *db);
    if (!db) { transient_free(image); return 0; }
    db->image=image;
    pthread_mutex_lock(&execution);
    start_call(image->fd,db);
    call.creating=1;
    empty_tree();
    return 1;
}

U kv_open(void) {
    size_t n=path_bytes;
    path_bytes=0;
    open_error=2;
    if (!n || n>=sizeof path || path[n-1]=='/') return 0;
    path[n]=0;
    open_error=7;
    int create=!mkdir(path,0700);
    if (!create && errno!=EEXIST) return 0;
    int fd=open(path,O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC|O_RDONLY);
    if (fd<0) return 0;
    struct stat st;
    if (fstat(fd,&st) || st.st_uid!=geteuid() || (st.st_mode&077)) goto reject;
    if (flock(fd,LOCK_EX|LOCK_NB)) {
        if (errno==EWOULDBLOCK) open_error=9;
        goto reject;
    }
    Word nonce=0;
    int action=2;
    if (create) {
        do arc4random_buf(&nonce,sizeof nonce); while (!nonce);
        if (!claim(fd,1,init_tag,nonce) || fsync(fd)) goto reject;
        KV_STOP("initializing");
        action=1;
    } else if (!marker(fd,0)) {
        action=resume_create(fd,&nonce);
        if (!action) { open_error=2; goto reject; }
    }
    if (!reclaim_stage(fd,KV_HEAD_STAGE,0) || !reclaim_stage(fd,KV_LOG_STAGE,1))
        goto reject;
    Resident *db=calloc(1,sizeof *db);
    if (!db) goto reject;
    pthread_mutex_lock(&execution);
    start_call(fd,db);
    call.initial_token=nonce;
    if (action==1) empty_tree();
    return action;
reject:
    close(fd);
    return 0;
}
// Finish the empty bulk tree, then mount it under the same directory lock.
U kv_created(U code) {
    int status=end_call((int)code);
    Word nonce=call.initial_token;
    start_call(call.root,call.db);
    call.initial_token=nonce;
    return status;
}

U kv_open_error(void) { return open_error; }
U kv_opened(U action,U status) {
    int fd=call.root;
    int error=end_call((int)status);
    if (!error && !call.db->live) error=7;
    if (!error && !call.image && (action==1 || call.initial_token)) {
        int parent=openat(fd,"..",O_DIRECTORY|O_CLOEXEC|O_RDONLY);
        if (parent<0 || !marker(fd,1) || fsync(fd) || fsync(parent)) error=7;
        if (parent>=0) close(parent);
        KV_STOP("format-published");
    }
    if (!error && !call.image) {
        Word ignored;
        if (owned(fd,1,init_tag,&ignored) && fremovexattr(fd,init_tag,0)) error=7;
    }
    Handle *h=NULL;
    if (!error && next_id<UINT64_MAX) h=malloc(sizeof *h);
    if (!h) {
        open_error=error ? error : 7;
        resident_close(call.db,fd);
    } else {
        *h=(Handle){.id=++next_id,.fd=fd,.db=call.db,.next=handles};
        handles=h;
        open_error=0;
    }
    U result=h ? h->id : 0;
    pthread_mutex_unlock(&execution);
    return result;
}

#include "transaction.h"

// Close can finish both generations using only the committed state. Do
// not replay or publish a possibly admitted transaction on an uncertain ID.
static int flush_close(Handle *h) {
    Resident *r=h->db;
    if (h->uncertain || r->image || !r->live ||
        (!r->saved[0].log_bytes && !r->saved[1].log_bytes)) return 0;
    start_call(h->fd,r);
    if (sigsetjmp(call.guard,0)) return end_call(7);
    if (!resident_resume()) return end_call(7);
    advance_checkpoint(r,1);
    return end_call(0);
}

U kv_close(U id) {
    pthread_mutex_lock(&execution);
    Handle **p=&handles;
    while (*p && (*p)->id!=id) p=&(*p)->next;
    int status=2;
    if (*p) {
        Handle *h=*p;
        *p=h->next;
        clear_tx(&h->tx);
        status=flush_close(h);
        if (resident_close(h->db,h->fd)) status=7;
        free(h);
    }
    pthread_mutex_unlock(&execution);
    return status;
}

static int key_order(const unsigned char *a,U n,const unsigned char *b,U m) {
    int cmp=memcmp(a,b,n<m ? n : m);
    return cmp ? cmp : (int)n-(int)m;
}

U kv_request(U id,U op,U k,U n) {
    const unsigned char *key=staging,*value=staging+256;
    if (!k || k>256 || n>65536) return kv_invalid(id);
    int order=0;
    if (op==4) {
        if (!n || n>256) return kv_invalid(id);
        order=key_order(key,k,value,n);
        if (order>0) return kv_invalid(id);
    } else if (op==8) {
        if (n) return kv_invalid(id);
    } else if (op!=6 && op!=7) return kv_invalid(id);
    pthread_mutex_lock(&execution);
    Handle *h=lookup(id);
    Pending *tx=NULL;
    if (!h) {
        h=owner(id);
        if (!h) { pthread_mutex_unlock(&execution); return 2; }
        tx=&h->tx;
        if (tx->failed) { pthread_mutex_unlock(&execution); return KV_ABORTED; }
    } else if (h->tx.id && op!=4) {
        pthread_mutex_unlock(&execution);
        return 9;
    }
    if (h->uncertain) { pthread_mutex_unlock(&execution); return 8; }
    start_call(h->fd,h->db);
    call.tx=tx;
    call.operation=op;
    // Only a range can populate the cache. Equal bounds can reuse a hit.
    // A transaction preview stays on the uncached path.
    if (op==4 && !(tx && tx->count)) {
        if (order<0) call.value_mode=VALUE_RANGE;
        else if (h->db->values) call.value_mode=VALUE_REUSE;
    }
    unsigned char *p=call.request;
    memcpy(p,header,19);
    pack(p+19,2,2);
    pack(p+21,4,k);
    memcpy(p+25,key,k);
    pack(p+25+k,4,n);
    if (n) memcpy(p+29+k,value,n);
    pack(p+29+k+n,2,65535);
    call.bytes=31+k+n;
    if (tx && op!=4) {
        U error=append_change(tx,op);
        if (error) {
            error=reject(h,error);
            pthread_mutex_unlock(&execution);
            return error;
        }
        call.operation=0; // staging must never fall through to autocommit
    }
    return 0;
}

U kv_finish(U status) {
    if (!status && call.commit && call.tx->count && !call.admitted && !call.ready) status=7;
    int result=end_call((int)status);
    if (!call.image && result==8) {
        for (Handle *h=handles;h;h=h->next)
            if (h->fd==call.root) {
                h->uncertain=1;
                clear_tx(&h->tx);
            }
    } else if (call.tx) {
        if (!result && call.commit) clear_tx(call.tx);
        else if (result && !(result==11 && call.missing)) call.tx->failed=1;
    }
    pthread_mutex_unlock(&execution);
    return result;
}
#include "range.h"
