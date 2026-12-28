#include "../sql/storage/layout.h"

// No change of cwd. The caller holds the SQL session mutex throughout.
// Lock the SQL root before looking at its marker, including during recovery.
static struct {
    int root,data,fresh,uncertain;
    Word identity;
} storage={.root=-1,.data=-1};

static int close_storage(void) {
    int error=esql_tree_close();
    if (storage.data>=0 && close(storage.data)) error=1;
    if (storage.root>=0 && close(storage.root)) error=1;
    storage.root=storage.data=-1;
    storage.fresh=storage.uncertain=0;
    storage.identity=0;
    return error;
}

static int same_data(void) {
    struct stat a,b;
    return owned(storage.root,1) && owned(storage.data,1) &&
           !fstat(storage.data,&a) && !fstatat(storage.root,"data",&b,AT_SYMLINK_NOFOLLOW) &&
           a.st_dev==b.st_dev && a.st_ino==b.st_ino;
}

static int storage_valid(void) {
    if (storage.root<0) return 1;
    Word identity;
    return same_data() && sql_format(storage.root,&identity)==2 &&
           identity==storage.identity;
}

static int lock_storage(char *path,int access) {
    char *slash=strrchr(path,'/');
    char *name=slash ? slash+1 : path;
    if (!*name || !strcmp(name,".") || !strcmp(name,"..")) return INVALID_INPUT;
    if (slash) *slash=0;
    int parent=open(slash ? (*path ? path : "/") : ".",O_RDONLY|O_DIRECTORY|O_CLOEXEC);
    if (parent<0) return INTERNAL;
    int flags=O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC;
    int root=openat(parent,name,flags);
    if (root<0 && errno==ENOENT) {
        if (access!=3) { close(parent); return DENIED; }
        if (!mkdirat(parent,name,0700)) storage.fresh=1;
        else if (errno!=EEXIST) { close(parent); return INTERNAL; }
        root=openat(parent,name,flags);
    }
    storage.root=root;
    if (close(parent) || !owned(root,1)) return INVALID_INPUT;
    if (flock(root,LOCK_EX|LOCK_NB)) return errno==EWOULDBLOCK ? BUSY : INTERNAL;
    if (storage.fresh) {
        // Never initialize an unmarked existing directory, even an empty one.
        int copy=fcntl(root,F_DUPFD_CLOEXEC,3);
        if (copy<0) return INTERNAL;
        DIR *list=fdopendir(copy);
        if (!list) { close(copy); return INTERNAL; }
        struct dirent *entry;
        errno=0;
        while ((entry=readdir(list))) {
            if (strcmp(entry->d_name,".") && strcmp(entry->d_name,"..")) break;
        }
        int empty=!entry && !errno;
        if (closedir(list) || !empty || mkdirat(root,"data",0700)) return INTERNAL;
    } else if (sql_format(root,&storage.identity)!=2) return INVALID_INPUT;

    int data=storage.data=openat(root,"data",flags);
    if (!same_data()) return INVALID_INPUT;
    if (flock(data,LOCK_EX|LOCK_NB)) return errno==EWOULDBLOCK ? BUSY : INTERNAL;
    if (!storage.fresh && !inspect_head(data,0,0,&storage.identity)) return INVALID_INPUT;
    return 0;
}

static int open_storage(unsigned mode,char *path,int access) {
    if (mode==SQL_PERSISTENT) {
        int status=lock_storage(path,access);
        if (status) return status;
    }
    unsigned char initial[32+META_SIZE];
    size_t n=initial_catalog(initial);
    int fresh=mode!=SQL_PERSISTENT || storage.fresh;
    int error=esql_tree_new(mode,storage.data,fresh,initial,n);
    if (error) return error==9 ? BUSY : INTERNAL;
    Word identity,generation;
    esql_tree_version(&identity,&generation);
    if (!fresh && identity!=storage.identity) return INTERNAL;
    storage.identity=identity;
    return 0;
}

static void stop_init(const char *point) {
#ifdef NX_EMBEDDED_STOP
    extern void host_stop(const char *);
    host_stop(point);
#else
    (void)point;
#endif
}

// Publish only after Naxus validates the recovered catalog and constraints.
static int confirm_storage(void) {
    if (storage.fresh) {
        if (!same_data() || !inspect_head(storage.data,0,0,&storage.identity) ||
            publish_marker(storage.root,storage.data,storage.identity,stop_init)) return INTERNAL;
        storage.fresh=0;
    }
    return storage_valid() ? 0 : INTERNAL;
}
