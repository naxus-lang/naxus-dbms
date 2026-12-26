// The SQL listener names one private pool per database. The flock is
// inherited by every engine; a new listener cannot collect a live branch.
typedef struct {
    Word source, child, pool_device, pool_inode;
    Word device, inode, root_device, root_inode;
} BranchLease;

static int branch_dir(int parent, const char *name) {
    return openat(parent,name,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
}

static int same_directory(int fd, Word device, Word inode) {
    struct stat st;
    return owned(fd,1) && !fstat(fd,&st) &&
        (Word)st.st_dev==device && (Word)st.st_ino==inode;
}

static int lease_matches(int pool, int d, Word source, BranchLease *lease, int retiring) {
    int owner=retiring ? pool : d;
    const char *file=retiring ? "retiring" : "lease";
    if (!read_file(owner,file,lease,sizeof *lease,1)) {
        // Older temporary branches bound the lease to the source and branch only.
        // A truncated new lease names the pool here, never this branch.
        Word old[4];
        if (retiring || !read_file(d,file,old,sizeof old,1)) return 0;
        *lease=(BranchLease){.source=old[0],.child=old[1],.device=old[2],.inode=old[3]};
    } else if (!same_directory(pool,lease->pool_device,lease->pool_inode) ||
               !same_directory(root_fd,lease->root_device,lease->root_inode)) return 0;
    return lease->source==source && lease->child && lease->child!=source &&
           (d<0 ? retiring : same_directory(d,lease->device,lease->inode));
}

enum { POOL_FILES, BRANCH_FILES, LOG_FILES };

// Validate the whole inventory before removing even a single known file.
// Never recurse into a directory supplied in place of a regular file.
static int inventory(int fd, int kind, const char *nodes, int retiring, int remove_files) {
    int copy=branch_dir(fd,".");
    if (copy<0) return 0;
    DIR *list=fdopendir(copy);
    if (!list) { close(copy); return 0; }
    int ok=1;
    while (ok) {
        errno=0;
        struct dirent *e=readdir(list);
        if (!e) { ok=!errno; break; }
        const char *name=e->d_name;
        if (!strcmp(name,".") || !strcmp(name,"..")) continue;
        if (kind==POOL_FILES) {
            ok=!strcmp(name,"branch") || (retiring && !strcmp(name,"retiring"));
            continue;
        }
        if (kind==BRANCH_FILES) {
            if (!retiring && !strcmp(name,"lease")) continue;
            if (!strcmp(name,"wal.d")) {
                int logs=branch_dir(fd,name);
                ok=owned(logs,1) && inventory(logs,LOG_FILES,NULL,0,remove_files);
                if (logs>=0) close(logs);
                if (ok && remove_files) ok=!unlinkat(fd,name,AT_REMOVEDIR);
                continue;
            }
            ok=!strcmp(name,nodes) || !strcmp(name,"tree.nxb") ||
               (strlen(name)==12 && !strncmp(name,".bulk.",6) &&
                strspn(name+6,"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")==6);
        } else ok=!strcmp(name,"a") || !strcmp(name,"b");
        struct stat st;
        ok=ok && !fstatat(fd,name,&st,AT_SYMLINK_NOFOLLOW) && S_ISREG(st.st_mode) &&
           st.st_uid==geteuid() && !(st.st_mode&077) && st.st_nlink==1;
        if (ok && remove_files) ok=!unlinkat(fd,name,0);
    }
    return !closedir(list) && ok;
}

static int branch_remove(int pool, Word source) {
    struct stat st;
    int retiring=!fstatat(pool,"retiring",&st,AT_SYMLINK_NOFOLLOW);
    if (!retiring && errno!=ENOENT) return 0;
    if (!inventory(pool,POOL_FILES,NULL,retiring,0)) return 0;
    int d=branch_dir(pool,"branch");
    if (d<0 && errno!=ENOENT) return 0;
    if (d<0 && !retiring) return 1;
    BranchLease lease={0};
    int ok=lease_matches(pool,d,source,&lease,retiring);
    if (ok && d>=0) {
        char nodes[32];
        snprintf(nodes,sizeof nodes,"nodes.%016llx",lease.child);
        ok=inventory(d,BRANCH_FILES,nodes,retiring,0) &&
           inventory(d,BRANCH_FILES,nodes,retiring,1);
        // Preserve proof of ownership through removal of the last directory.
        if (ok && !retiring) {
            if (lease.pool_inode) {
                ok=!renameat(d,"lease",pool,"retiring");
                retiring=ok;
            } else ok=!unlinkat(d,"lease",0);
        }
        if (ok) {
            stop_at("preview-retiring");
            ok=!fstatat(pool,"branch",&st,AT_SYMLINK_NOFOLLOW) &&
               st.st_dev==(dev_t)lease.device && st.st_ino==(ino_t)lease.inode &&
               !unlinkat(pool,"branch",AT_REMOVEDIR);
        }
    }
    if (d>=0) close(d);
    if (ok && retiring) {
        stop_at("preview-retired");
        ok=!unlinkat(pool,"retiring",0);
    }
    return ok;
}

// Only the normal preview entry point names a pool. Neither the protocol
// nor the SQL script supplies a path. Do not follow a pre-existing symlink.
static char pool_path[96];
static int preview_pool(int create) {
    snprintf(pool_path,sizeof pool_path,"/tmp/naxus-sql-%lu-%016llx",
             (unsigned long)geteuid(),db_token);
    int fresh=create && !mkdir(pool_path,0700);
    if (create && !fresh && errno!=EEXIST) return -1;
    int pool=branch_dir(AT_FDCWD,pool_path);
    // Reuse only a marked workspace. Even an empty pre-existing directory
    // could have been created by another user process for a different purpose.
    struct stat st;
    if (pool>=0 && !fresh && fstatat(pool,"retiring",&st,AT_SYMLINK_NOFOLLOW) &&
        (fstatat(pool,"branch",&st,AT_SYMLINK_NOFOLLOW) || !S_ISDIR(st.st_mode))) {
        close(pool);
        return -1;
    }
    return pool;
}

static int retire_pool(int pool) {
    if (!branch_remove(pool,db_token)) return 0;
    if (!*pool_path) return 1;
    struct stat a,b;
    return !fstat(pool,&a) && !lstat(pool_path,&b) && a.st_dev==b.st_dev &&
           a.st_ino==b.st_ino && !rmdir(pool_path);
}

static void preview_recover(void) {
    if (format!=2) return;
    int pool=preview_pool(0);
    if (owned(pool,1) && distinct_parent(pool) && !flock(pool,LOCK_EX|LOCK_NB))
        retire_pool(pool);
    if (pool>=0) close(pool);
    pool_path[0]=0;
}

static int branch_claim(int pool, Word child) {
    if (!branch_remove(pool,db_token) || mkdirat(pool,"branch",0700)) return -1;
    int d=branch_dir(pool,"branch");
    struct stat st,p,r;
    if (!owned(d,1) || fstat(d,&st) || fstat(pool,&p) || fstat(root_fd,&r)) return -1;
    BranchLease lease={db_token,child,(Word)p.st_dev,p.st_ino,
                       (Word)st.st_dev,st.st_ino,(Word)r.st_dev,r.st_ino};
    int f=openat(d,"lease",O_CREAT|O_EXCL|O_WRONLY|O_NOFOLLOW,0600);
    int written=f>=0 && transfer(f,&lease,sizeof lease,1);
    if (f<0 || close(f) || !written) {
        // Only this live creator can undo a short lease write.
        if (f>=0) unlinkat(d,"lease",0);
        struct stat current;
        if (!fstatat(pool,"branch",&current,AT_SYMLINK_NOFOLLOW) &&
            current.st_dev==st.st_dev && current.st_ino==st.st_ino &&
            !unlinkat(pool,"branch",AT_REMOVEDIR)) retire_pool(pool);
        return -1;
    }
    stop_at("preview-claimed");
    return d;
}
