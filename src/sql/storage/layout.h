// The server and embedded SQL own the root, not just the tree below it.
// All checks and publication use directory descriptors, including init.
static int owned_info(int fd,int directory,struct stat *s) {
    return fd>=0 && !fstat(fd,s) && s->st_uid==geteuid() && !(s->st_mode&077)
        && (directory ? S_ISDIR(s->st_mode) : (S_ISREG(s->st_mode) && s->st_nlink==1));
}

static int owned(int fd,int directory) {
    struct stat s;
    return owned_info(fd,directory,&s);
}

static int file_bytes(int fd,void *data,size_t n,int writing) {
    unsigned char *p=data;
    while (n) {
        ssize_t k=writing ? write(fd,p,n) : read(fd,p,n);
        if (k<0 && errno==EINTR) continue;
        if (k<=0) return 0;
        p+=k;
        n-=k;
    }
    return 1;
}

static int read_file(int dir,const char *name,void *out,size_t n,int exact) {
    int f=openat(dir,name,O_RDONLY|O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC);
    if (f<0) return 0;
    char extra;
    int ok=owned(f,0) && file_bytes(f,out,n,0) && (!exact || read(f,&extra,1)==0);
    return !close(f) && ok;
}

static int sql_format(int root,Word *identity) {
    unsigned char marker[16];
    struct stat st;
    if (!fstatat(root,"KV_FORMAT",&st,AT_SYMLINK_NOFOLLOW) || errno!=ENOENT ||
        !read_file(root,"SQL_FORMAT",marker,sizeof marker,1)) return 0;
    *identity=number(marker+8,8);
    if (!memcmp(marker,"NXSQL001",8)) return 1;
    return !memcmp(marker,"NXSQL002",8) ? 2 : 0;
}

static int head_format(const unsigned char *h,int branch) {
    return !memcmp(h,branch ? "NXB2" : "NXH2",4) || !memcmp(h,branch ? "NXB3" : "NXH3",4);
}

static int inspect_head(int data,int branch,int fresh,Word *identity) {
    unsigned char h[12];
    if (!read_file(data,"tree.nxb",h,sizeof h,0) || !head_format(h,branch)) return 0;
    if (fresh) *identity=number(h+4,8);
    if (*identity!=number(h+4,8)) return 0;
    char name[32];
    snprintf(name,sizeof name,"nodes.%016llx",*identity);
    if (!read_file(data,name,NULL,0,0)) return 0;
    int logs=openat(data,"wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);
    if (logs<0) return fresh && errno==ENOENT;
    int ok=owned(logs,1) && read_file(logs,"a",NULL,0,0) && read_file(logs,"b",NULL,0,0);
    return !close(logs) && ok;
}

static int publish_marker(int root,int data,Word identity,void (*stop)(const char *)) {
    unsigned char marker[16]="NXSQL002";
    encode(marker+8,8,identity);
    if (fsync(data) || fsync(root)) return 1;
    stop("init-data");
    int f=openat(root,".initializing",O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
    if (f<0) return 1;
    int ok=file_bytes(f,marker,sizeof marker,1) && !fsync(f);
    if (close(f) || !ok) return 1;
    stop("init-marker");
    struct stat st;
    if (!fstatat(root,"SQL_FORMAT",&st,AT_SYMLINK_NOFOLLOW) || errno!=ENOENT ||
        renameat(root,".initializing",root,"SQL_FORMAT") || fsync(root)) return 1;
    int parent=openat(root,"..",O_RDONLY|O_DIRECTORY|O_CLOEXEC);
    if (parent<0) return 1;
    int error=fsync(parent);
    return close(parent) || error;
}
