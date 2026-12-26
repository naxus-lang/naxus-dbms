// NXK1 publishes whole allocation epochs. Unlike NXD1 their transaction
// numbers can jump by any amount. Always overwrite the other physical slot.
enum { KV_PAGE=4096 };
typedef struct {
    U stride, seq;
    dev_t dev;
    ino_t ino;
    int enabled, side, damaged;
} KVHead;
static KVHead kv_head;

static U kv_offset(U stride,int side) {
    return KV_PAGE+stride*side;
}

static U select_kv_head(int h,const struct stat *st,unsigned char *b,U *total) {
    U stride=unpack(b+12,8), id=unpack(b+4,8);
    if (st->st_nlink!=1 || stride<KV_PAGE || stride>(1ULL<<31) || (stride&(stride-1)) ||
        unpack(b+20,8)!=~stride || unpack(b+28,4)!=crc32(0,b,28) ||
        *total!=kv_offset(stride,2)) exit(2);
    HeadSlot a=read_slot(h,stride,kv_offset(stride,0),id,1);
    HeadSlot c=read_slot(h,stride,kv_offset(stride,1),id,1);
    if (!a.image && !c.image) exit(2);
    if (a.seq==c.seq && (a.bytes!=c.bytes || memcmp(a.image,c.image,a.bytes))) exit(2);
    kv_head=(KVHead){.stride=stride,.dev=st->st_dev,.ino=st->st_ino,
        .enabled=1,.side=c.seq>a.seq,.damaged=!a.image || !c.image};
    HeadSlot best=kv_head.side ? c : a;
    memcpy(b,best.image,HEAD);
    *total=best.bytes;
    free(a.image);
    free(c.image);
    return best.pos;
}

#ifdef NX_EMBEDDED
// Only installation and growth replace the inode. Start both slots with
// identical roots so a missing slot with no WAL is always an error.
static int initialize_kv_head(int h,const unsigned char *map,U bytes) {
    U stride=KV_PAGE;
    while (stride<bytes+PAIR_TAG) stride*=2;
    struct stat st;
    if (stride>(1ULL<<31) || ftruncate(h,(off_t)kv_offset(stride,2)) || fstat(h,&st)) return 7;
    unsigned char anchor[HEAD]="NXK1", tag[PAIR_TAG];
    pack(anchor+4,8,token);
    pack(anchor+12,8,stride);
    pack(anchor+20,8,~stride);
    pack(anchor+28,4,crc32(0,anchor,28));
    write_at(h,anchor,HEAD,0);
    pack(tag,8,bytes);
    pack(tag+8,8,~bytes);
    for (int i=0;i<2;i++) {
        U pos=kv_offset(stride,i);
        write_at(h,tag,PAIR_TAG,pos);
        write_at(h,map,bytes,pos+PAIR_TAG);
    }
    kv_head=(KVHead){.stride=stride,.seq=kv_head.seq,.dev=st.st_dev,.ino=st.st_ino,
                     .enabled=1};
    return 0;
}

static int matches_kv_head(const struct stat *st) {
    return S_ISREG(st->st_mode) && st->st_uid==geteuid() && !(st->st_mode&077) &&
           st->st_nlink==1 && st->st_dev==kv_head.dev && st->st_ino==kv_head.ino &&
           (U)st->st_size==kv_offset(kv_head.stride,2);
}

// Cold recovery uses a scoped descriptor. A mounted handle may take
// ownership of a validated descriptor for subsequent publications.
static int open_kv_head(void) {
    int h=openat(dir,"tree.nxb",O_RDWR|O_NOFOLLOW|O_CLOEXEC|O_NONBLOCK);
    struct stat st;
    if (h<0 || fstat(h,&st) || !matches_kv_head(&st)) exit(7);
    return h;
}

static int publish_kv_slot(const unsigned char *map,U bytes,Pacer *p) {
    int h=call.maintaining ? resident_head() : open_kv_head();
    int side=1-kv_head.side;
    U pos=kv_offset(kv_head.stride,side);
    unsigned char tag[PAIR_TAG];
    pack(tag,8,bytes);
    pack(tag+8,8,~bytes);
    write_at(h,tag,PAIR_TAG,pos);
    boundary("kv-tag");
#ifdef NX_EMBEDDED_STOP
    write_at(h,map,bytes/2,pos+PAIR_TAG);
    boundary("kv-half");
#endif
    write_paced(p,h,map,bytes,pos+PAIR_TAG);
    boundary("kv-written");
#ifdef NX_EMBEDDED_TEST
    extern int host_interrupt(void);
    if (call.maintaining && host_interrupt()) return 7;
#endif
    if (HEAD_SYNC(h)) return 7;
    boundary("kv-synced");
    if (!call.maintaining && close(h)) return 7;
    kv_head.side=side;
    kv_head.damaged=0;
    boundary("published");
    return 0;
}
#endif
