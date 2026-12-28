// macOS: bind each ownership record to the exact object, including its
// creation time. A copied tag or a reused name does not authorize cleanup.
#include <sys/xattr.h>

#ifdef NX_EMBEDDED_STOP
extern int host_half(void);
extern void host_stop(const char *);
#define KV_STOP(name) host_stop(name)
#else
#define KV_STOP(name) ((void)0)
#endif

typedef struct { Word dev, ino, seconds, nanos, token; } Ownership;
static const char init_tag[]="org.naxus.kv.initializing.v1";
static const char log_tag[]="org.naxus.kv.new-log.v1";
static const char node_tag[]="org.naxus.kv.new-nodes.v1";
static const char stage_tag[]="org.naxus.kv.stage.v1";
static const char temp_tag[]="org.naxus.kv.temporary.v1";

static int private_object(int fd,int directory,Ownership *id) {
    struct stat st;
    if (fstat(fd,&st) || st.st_uid!=geteuid() || (st.st_mode&077) ||
        (directory ? !S_ISDIR(st.st_mode) : (!S_ISREG(st.st_mode) || st.st_nlink!=1)))
        return 0;
    *id=(Ownership){st.st_dev,st.st_ino,st.st_birthtimespec.tv_sec,
                    st.st_birthtimespec.tv_nsec,0};
    return 1;
}

static int claim(int fd,int directory,const char *tag,Word nonce) {
    Ownership id;
    if (!private_object(fd,directory,&id)) return 0;
    id.token=nonce;
    return !fsetxattr(fd,tag,&id,sizeof id,0,XATTR_CREATE);
}

static int owned(int fd,int directory,const char *tag,Word *nonce) {
    Ownership actual,saved;
    if (!private_object(fd,directory,&actual) ||
        fgetxattr(fd,tag,&saved,sizeof saved,0,0)!=sizeof saved) return 0;
    actual.token=saved.token;
    if (memcmp(&actual,&saved,sizeof actual)) return 0;
    *nonce=saved.token;
    return 1;
}

static int same_entry(int d,const char *name,int fd) {
    struct stat a,b;
    return !fstat(fd,&a) && !fstatat(d,name,&b,AT_SYMLINK_NOFOLLOW) &&
           a.st_dev==b.st_dev && a.st_ino==b.st_ino;
}

static int absent(int d,const char *name) {
    struct stat st;
    return fstatat(d,name,&st,AT_SYMLINK_NOFOLLOW)<0 && errno==ENOENT;
}

// Only these two unpublished slots are ours. Never enumerate and delete
// arbitrary .bulk.* or .wal.* entries in a user's store.
#ifdef NX_EMBEDDED_SQL
#define KV_HEAD_STAGE ".bulk.NXSQL2"
#define KV_LOG_STAGE ".wal.NXSQL2"
#else
#define KV_HEAD_STAGE ".bulk.NXKV01"
#define KV_LOG_STAGE ".wal.NXKV01"
#endif
static int empty_log(int d,const char *name) {
    struct stat st;
    if (fstatat(d,name,&st,AT_SYMLINK_NOFOLLOW)) return errno==ENOENT;
    if (!S_ISREG(st.st_mode) || st.st_size) return 0;
    int f=openat(d,name,O_RDONLY|O_NONBLOCK|O_NOFOLLOW|O_CLOEXEC);
    if (f<0) return 0;
    Word owner;
    int ok=owned(f,0,log_tag,&owner) && !fstat(d,&st) && owner==st.st_ino &&
           same_entry(d,name,f);
    close(f);
    return ok;
}

static int reclaim_stage(int root,const char *name,int directory) {
    if (absent(root,name)) return 1;
    int fd=openat(root,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK|
                  (directory ? O_DIRECTORY : 0));
    if (fd<0) return errno==ENOENT;
    struct stat parent;
    Word owner;
    int ok=!fstat(root,&parent) && owned(fd,directory,stage_tag,&owner) &&
           owner==parent.st_ino && same_entry(root,name,fd);
    if (ok && directory) {
        ok=empty_log(fd,"a") && empty_log(fd,"b");
        if (ok && unlinkat(fd,"a",0) && errno!=ENOENT) ok=0;
        if (ok && unlinkat(fd,"b",0) && errno!=ENOENT) ok=0;
    }
    if (ok) ok=!unlinkat(root,name,directory ? AT_REMOVEDIR : 0);
    close(fd);
    return ok;
}

// The directory flock is held throughout initialization and recovery.
// Never infer an unfinished create from a missing KV_FORMAT alone.
static int resume_create(int root,Word *nonce) {
    if (!absent(root,"KV_FORMAT") || !owned(root,1,init_tag,nonce) || !*nonce) return 0;
    if (!absent(root,"tree.nxb")) {
        unsigned char header[12];
        int f=openat(root,"tree.nxb",O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (f<0) return 0;
        int ok=read(f,header,sizeof header)==sizeof header && !memcmp(header,"NXH2",4);
        close(f);
        Word n=0;
        if (!ok) return 0;
        for (int i=4;i<12;i++) n=(n<<8)|header[i];
        return n==*nonce ? 2 : 0;
    }
    if (!absent(root,"wal.d")) return 0;
    char name[32];
    snprintf(name,sizeof name,"nodes.%016llx",*nonce);
    if (!absent(root,name)) {
        int f=openat(root,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
        if (f<0) return 0;
        Word token;
        int ok=owned(f,0,node_tag,&token) && token==*nonce &&
               same_entry(root,name,f) && !unlinkat(root,name,0);
        close(f);
        if (!ok) return 0;
    }
    return 1;
}
