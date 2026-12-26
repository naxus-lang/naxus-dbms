// Work only on a private cold copy. Even tx-view may replay a WAL or
// truncate an unpublished suffix. The old DB remains locked until exit.
static int copy_file(int from, int to, const char *name) {
    int in=openat(from,name,O_RDONLY|O_NOFOLLOW|O_NONBLOCK);
    if (!owned(in,0)) return 0;
    int out=openat(to,name,O_WRONLY|O_CREAT|O_EXCL,0600);
    if (out<0) return 0;
    unsigned char data[65536];
    ssize_t n;
    while ((n=read(in,data,sizeof data))>0)
        if (!transfer(out,data,n,1)) return 0;
    return !n && !close(in) && !close(out);
}

static int distinct_parent(int parent) {
    struct stat source,s,up;
    if (fstat(root_fd,&source)) return 0;
    int d=dup(parent);
    for (;;) {
        if (fstat(d,&s) || (s.st_ino==source.st_ino && s.st_dev==source.st_dev)) return 0;
        int next=openat(d,"..",O_RDONLY|O_DIRECTORY);
        if (fstat(next,&up) || close(d)) return 0;
        if (s.st_ino==up.st_ino && s.st_dev==up.st_dev) return !close(next);
        d=next;
    }
}

static char source_nodes[32];
static int prepare_migration(const char *dir, const char *dest) {
    char path[PATH_MAX];
    if (!*dest || strlen(dest)>=sizeof path) return 0;
    strcpy(path,dest);
    char *base=strrchr(path,'/');
    if (base) *base++=0;
    int parent=open(base ? (*path ? path : "/") : ".",O_RDONLY|O_DIRECTORY);
    if (!base) base=path;
    int rc=database(dir,0);
    if (rc!=1) return rc;
    if (format!=1 || !distinct_parent(parent) || mkdirat(parent,base,0700)) return 0;
    int dst=openat(parent,base,O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    if (!owned(dst,1) || flock(dst,LOCK_EX|LOCK_NB) || fchdir(dst) ||
        mkdir(".source",0700) || mkdir(".source/wal.d",0700) || mkdir("data",0700)) return 0;
    int copy=open(".source",O_RDONLY|O_DIRECTORY);
    int a=openat(data_fd,"wal.d",O_RDONLY|O_DIRECTORY|O_NOFOLLOW);
    int b=openat(copy,"wal.d",O_RDONLY|O_DIRECTORY);
    snprintf(source_nodes,sizeof source_nodes,"nodes.%016llx",db_token);
    if (!copy_file(data_fd,copy,"tree.nxb") || !copy_file(data_fd,copy,source_nodes) ||
        !copy_file(a,b,"a") || !copy_file(a,b,"b") ||
        close(a) || close(b) || close(parent) || close(data_fd)) return 0;
    root_fd=dst;
    data_fd=copy;
    migration_fd=open(".bulk",O_RDWR|O_CREAT|O_EXCL,0600);
    return migration_fd>=0 && !unlink(".bulk");
}

static int spool_pair(void) {
    unsigned char h[6];
    encode(h,2,2);
    encode(h+2,4,key_size);
    if (!transfer(migration_fd,h,6,1) || !transfer(migration_fd,key,key_size,1)) return 0;
    encode(h,4,value_size);
    return transfer(migration_fd,h,4,1) && transfer(migration_fd,value,value_size,1);
}

uint64_t sql_migrate(void) {
    // Emit a new sorted bulk image with a fresh tree token and generation 0.
    // Layout 1 keeps the old INTEGER row bytes. Convert all definitions.
    unsigned char all=3,h[19],end[2]={255,255};
    if (!transfer(link_fd,&all,1,1) || !transfer(link_fd,h,19,0) || memcmp(h,header,19) ||
        !transfer(migration_fd,h,19,1)) return INTERNAL;
    Word defs=0;
    int found,first=1;
    while ((found=base_next())==1) {
        key_size=base_key_size;
        memcpy(key,base_key,key_size);
        value_size=base_value_size;
        memcpy(value,base_value,value_size);
        if (first) {
            if (key_size!=1 || key[0]!=0x10) return INTERNAL;
            first=0;
            value_size=META_SIZE;
        } else if (key[0]==0x12) {
            name_count=table_name=0;
            if (decode_schema() || assign_columns()) return INTERNAL;
            format=2;
            value_size=encode_schema(value);
            format=1;
            ++defs;
        } else if (key[0]==0x20) {
            if (key_size!=9 || !number(key+1,4) || number(key+1,4)>last_id) return INTERNAL;
        } else if (key[0]!=0x11) return INTERNAL;
        if (!spool_pair()) return INTERNAL;
    }
    if (found<0 || first || defs!=live || !transfer(migration_fd,end,2,1) || reap()) return INTERNAL;
    format=2;
    encode_meta(value);
    if (pwrite(migration_fd,value,META_SIZE,30)!=META_SIZE || lseek(migration_fd,0,SEEK_SET)<0)
        return INTERNAL;
    if (unlinkat(data_fd,source_nodes,0) || unlinkat(data_fd,"tree.nxb",0) ||
        unlink(".source/wal.d/a") || unlink(".source/wal.d/b") || rmdir(".source/wal.d") ||
        close(data_fd) || rmdir(".source")) return INTERNAL;
    data_fd=open("data",O_RDONLY|O_DIRECTORY);
    creating=1;
    return owned(data_fd,1) ? 0 : INTERNAL;
}

static int load_migration(void) {
    unsigned char b[65536];
    ssize_t n;
    while ((n=read(migration_fd,b,sizeof b))>0)
        if (!transfer(link_fd,b,n,1)) return INTERNAL;
    if (n || close(migration_fd) || shutdown(link_fd,SHUT_WR) || reap()) return INTERNAL;
    migration_fd=-1;
    return 1;
}
